package core

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// The write-ahead log (WAL) is how a node survives a crash. Raft's safety
// argument assumes three things are on disk before a node replies to anyone:
//   - its current term and vote (HardState), or it could vote twice in a term;
//   - every log entry it acknowledged to the leader, or a "committed" entry
//     could disappear after a crash and a different value could take its place.
//
// Layout: one append-only file of records.
//
//	record = crc32c(4) | length(4) | type(1) | payload(length)
//
// The CRC covers type+payload. A crash in the middle of a write leaves a torn
// last record; on recovery we detect it with the CRC and cut the file there.
// Anything cut was never fsynced, so it was never acknowledged to anyone.
//
// Record types:
//   - hardState: term, vote
//   - entry:     one log entry
//   - truncate:  "drop every entry with index >= N" (a follower replacing a
//     conflicting suffix of its log with the leader's entries)

const (
	recHardState uint8 = 1
	recEntry     uint8 = 2
	recTruncate  uint8 = 3

	walHeaderSize = 9 // crc(4) + length(4) + type(1)
	walFileName   = "raft.wal"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrWALCorrupt means a record in the middle of the file is damaged, which a
// crash alone cannot cause (only the last record can be torn).
var ErrWALCorrupt = errors.New("core: WAL corrupt")

// WAL is the on-disk log of one node. It is not safe for concurrent use; the
// node's disk goroutine is its only user after recovery.
type WAL struct {
	f       *os.File
	w       *bufio.Writer
	doFsync bool // false only in tests and in a "no fsync" experiment setting
	scratch encoder
}

// Recovered is what a node gets back from its WAL after a restart.
type Recovered struct {
	HardState HardState
	Entries   []Entry // contiguous, starting at index 1
}

// OpenWAL opens (or creates) the WAL in dir and replays it.
// doFsync=false skips fsync (faster, not crash-safe; used only in tests).
func OpenWAL(dir string, doFsync bool) (*WAL, Recovered, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, Recovered{}, err
	}
	path := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, Recovered{}, err
	}
	rec, goodSize, err := replay(f)
	if err != nil {
		f.Close()
		return nil, Recovered{}, err
	}
	// Cut a torn tail (if any) and continue appending after the last good record.
	if err := f.Truncate(goodSize); err != nil {
		f.Close()
		return nil, Recovered{}, err
	}
	if _, err := f.Seek(goodSize, io.SeekStart); err != nil {
		f.Close()
		return nil, Recovered{}, err
	}
	return &WAL{f: f, w: bufio.NewWriterSize(f, 1<<20), doFsync: doFsync}, rec, nil
}

// replay reads every record and rebuilds the hard state and log.
// It returns the byte offset just past the last good record.
func replay(f *os.File) (Recovered, int64, error) {
	var rec Recovered
	r := bufio.NewReaderSize(f, 1<<20)
	var off int64
	hdr := make([]byte, walHeaderSize)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			// EOF exactly on a record boundary is a clean end; a partial header is a torn tail.
			return rec, off, nil
		}
		crc := binary.BigEndian.Uint32(hdr[0:4])
		n := binary.BigEndian.Uint32(hdr[4:8])
		typ := hdr[8]
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return rec, off, nil // torn tail
		}
		h := crc32.New(crcTable)
		h.Write([]byte{typ})
		h.Write(payload)
		if h.Sum32() != crc {
			// A bad CRC on the last record is a torn write; anything after it
			// means real corruption.
			if _, err := r.Peek(1); err == io.EOF {
				return rec, off, nil
			}
			return rec, off, fmt.Errorf("%w: bad checksum at offset %d", ErrWALCorrupt, off)
		}
		d := decoder{b: payload}
		switch typ {
		case recHardState:
			rec.HardState = HardState{Term: d.u64(), Vote: d.str()}
		case recEntry:
			e := d.entry()
			last := uint64(len(rec.Entries))
			if e.Index <= last {
				// An entry rewritten at an old index replaces that suffix.
				rec.Entries = rec.Entries[:e.Index-1]
			} else if e.Index != last+1 {
				return rec, off, fmt.Errorf("%w: gap in log, index %d after %d", ErrWALCorrupt, e.Index, last)
			}
			rec.Entries = append(rec.Entries, e)
		case recTruncate:
			from := d.u64()
			if from >= 1 && from-1 < uint64(len(rec.Entries)) {
				rec.Entries = rec.Entries[:from-1]
			}
		default:
			return rec, off, fmt.Errorf("%w: unknown record type %d", ErrWALCorrupt, typ)
		}
		if d.err != nil {
			return rec, off, fmt.Errorf("%w: bad record at offset %d: %v", ErrWALCorrupt, off, d.err)
		}
		off += int64(walHeaderSize) + int64(n)
	}
}

func (w *WAL) writeRecord(typ uint8, payload []byte) error {
	var hdr [walHeaderSize]byte
	h := crc32.New(crcTable)
	h.Write([]byte{typ})
	h.Write(payload)
	binary.BigEndian.PutUint32(hdr[0:4], h.Sum32())
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	hdr[8] = typ
	if _, err := w.w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.w.Write(payload)
	return err
}

// SaveHardState writes the term and vote and syncs immediately: a vote must be
// durable before the node replies to the candidate.
func (w *WAL) SaveHardState(hs HardState) error {
	w.scratch.b = w.scratch.b[:0]
	w.scratch.u64(hs.Term)
	w.scratch.str(hs.Vote)
	if err := w.writeRecord(recHardState, w.scratch.b); err != nil {
		return err
	}
	return w.Sync()
}

// Append buffers entries. They are not durable until Sync returns.
func (w *WAL) Append(entries []Entry) error {
	for _, e := range entries {
		w.scratch.b = w.scratch.b[:0]
		w.scratch.entry(e)
		if err := w.writeRecord(recEntry, w.scratch.b); err != nil {
			return err
		}
	}
	return nil
}

// Truncate records that every entry with index >= from is gone.
func (w *WAL) Truncate(from uint64) error {
	w.scratch.b = w.scratch.b[:0]
	w.scratch.u64(from)
	return w.writeRecord(recTruncate, w.scratch.b)
}

// Sync flushes buffered records and fsyncs the file. One Sync can cover many
// Append calls; that is "group commit", and it is the main reason a Raft log
// can keep up with thousands of writes per second on an ordinary disk.
func (w *WAL) Sync() error {
	if err := w.w.Flush(); err != nil {
		return err
	}
	if !w.doFsync {
		return nil
	}
	return w.f.Sync()
}

// Close flushes and closes the file.
func (w *WAL) Close() error {
	if err := w.Sync(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}
