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
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// The write-ahead log (WAL) is how a node survives a crash. Raft's safety
// argument assumes three things are on disk before a node replies to anyone:
//   - its current term and vote (HardState), or it could vote twice in a term;
//   - every log entry it acknowledged to the leader, or a "committed" entry
//     could disappear after a crash and a different value could take its place.
//
// Layout: a directory of append-only segment files, plus snapshot files
// (snapshot.go). Each segment is a sequence of records:
//
//	record = crc32c(4) | length(4) | type(1) | payload(length)
//
// The CRC covers type+payload. A crash in the middle of a write leaves a torn
// last record in the newest segment; on recovery we detect it with the CRC and
// cut the file there. Anything cut was never fsynced, so it was never
// acknowledged to anyone. Damage anywhere else is real corruption.
//
// Record types:
//   - hardState: term, vote
//   - entry:     one log entry
//   - truncate:  "drop every entry with index >= N" (a follower replacing a
//     conflicting suffix of its log with the leader's entries)
//   - snapshot:  "the log was reset to snapshot N" (a follower installed a
//     snapshot from the leader; every entry before this record is gone)
//
// Durable writes use fdatasync on preallocated segments (Linux): each new
// segment is extended to SegmentBytes of zeros up front, so an append never
// changes the file size and fdatasync flushes only the data, not inode
// metadata. A zero record header therefore marks the end of the log. Recovery
// tells a torn write from corruption by what follows it: only zeros (never
// written) means torn; real records after a bad one means corruption.
//
// Segments are what make compaction cheap (the same design as etcd's WAL).
// When a segment reaches SegmentBytes, writing moves to a new one, which
// starts with the current HardState. Once a snapshot at index S is durable,
// the oldest segments whose entries are all <= S are simply deleted. Only a
// PREFIX of segments is ever deleted: a later segment can hold a truncate or
// snapshot record that cancels entries in an earlier one, and deleting a
// segment from the middle could bring those cancelled entries back.

const (
	recHardState uint8 = 1
	recEntry     uint8 = 2
	recTruncate  uint8 = 3
	recSnapshot  uint8 = 4

	walHeaderSize = 9 // crc(4) + length(4) + type(1)
	segPrefix     = "raft-"
	segSuffix     = ".wal"
	legacyWALName = "raft.wal" // the single-file WAL of earlier versions

	// DefaultSegmentBytes is the size at which the WAL moves to a new segment.
	DefaultSegmentBytes = 64 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrWALCorrupt means a record that a crash alone cannot damage is damaged
// (only the last record of the newest segment can be torn).
var ErrWALCorrupt = errors.New("core: WAL corrupt")

// WAL is the on-disk log of one node. It is not safe for concurrent use; the
// node's disk goroutine is its only user after recovery. Snapshot files are
// written by their own functions and only share the directory.
type WAL struct {
	dir      string
	doFsync  bool // false only in tests and in a "no fsync" experiment setting
	prealloc bool // preallocate segments (Linux; see dataSync)
	segBytes int64
	segs     []walSegment // oldest first; the last one is being written
	f        *os.File
	w        *bufio.Writer
	size     int64     // bytes in the active segment
	hs       HardState // last hard state written, repeated at the top of each new segment
	scratch  encoder
	// syncDelay is added to every fsync (experiments only: a fail-slow disk).
	syncDelay atomic.Int64
}

type walSegment struct {
	seq      uint64
	maxIndex uint64 // highest entry index ever written to it (0 = none)
}

func segName(seq uint64) string { return fmt.Sprintf("%s%016d%s", segPrefix, seq, segSuffix) }

// Recovered is what a node gets back from its WAL after a restart.
type Recovered struct {
	HardState HardState
	// Snapshot is the newest snapshot on disk (nil if none). The state machine
	// starts from it.
	Snapshot *Snapshot
	// Entries are the log after the snapshot: contiguous, starting at
	// Snapshot.Index+1 (or at 1 without a snapshot).
	Entries []Entry
}

// OpenWAL opens (or creates) the WAL in dir and replays it, with the default
// segment size. doFsync=false skips fsync (faster, not crash-safe; tests only).
func OpenWAL(dir string, doFsync bool) (*WAL, Recovered, error) {
	return openWAL(dir, doFsync, DefaultSegmentBytes, true)
}

func openWAL(dir string, doFsync bool, segBytes int64, prealloc bool) (*WAL, Recovered, error) {
	if segBytes <= 0 {
		segBytes = DefaultSegmentBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, Recovered{}, err
	}
	// Earlier versions kept one file; it becomes the first segment.
	if _, err := os.Stat(filepath.Join(dir, legacyWALName)); err == nil {
		if err := os.Rename(filepath.Join(dir, legacyWALName), filepath.Join(dir, segName(0))); err != nil {
			return nil, Recovered{}, err
		}
	}
	snap, err := loadNewestSnapshot(dir)
	if err != nil {
		return nil, Recovered{}, err
	}
	seqs, err := listSegments(dir)
	if err != nil {
		return nil, Recovered{}, err
	}

	p := replayer{}
	if snap != nil {
		p.rec.Snapshot = snap
		p.base, p.snapIdx = snap.Index, snap.Index
	}
	w := &WAL{dir: dir, doFsync: doFsync, segBytes: segBytes, prealloc: prealloc && canPreallocate}
	var goodSize int64
	for i, seq := range seqs {
		last := i == len(seqs)-1
		p.maxIndex = 0
		size, err := p.replayFile(filepath.Join(dir, segName(seq)), last)
		if err != nil {
			return nil, Recovered{}, err
		}
		w.segs = append(w.segs, walSegment{seq: seq, maxIndex: p.maxIndex})
		goodSize = size
	}
	if n := len(p.rec.Entries); n > 0 && p.rec.Entries[0].Index != p.base+1 {
		return nil, Recovered{}, fmt.Errorf("%w: log starts at %d but the snapshot ends at %d", ErrWALCorrupt, p.rec.Entries[0].Index, p.base)
	}
	w.hs = p.rec.HardState

	if len(w.segs) == 0 {
		if err := w.createSegment(0); err != nil {
			return nil, Recovered{}, err
		}
		return w, p.rec, nil
	}
	// Continue appending after the last good record of the newest segment,
	// cutting a torn tail if there is one.
	path := filepath.Join(dir, segName(w.segs[len(w.segs)-1].seq))
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, Recovered{}, err
	}
	// Cut everything after the last good record (a torn write, or old
	// preallocated zeros), then reserve the segment's space again.
	if err := f.Truncate(goodSize); err != nil {
		f.Close()
		return nil, Recovered{}, err
	}
	if w.prealloc && goodSize < segBytes {
		if err := preallocate(f, segBytes); err != nil {
			f.Close()
			return nil, Recovered{}, err
		}
		if err := f.Sync(); err != nil { // the new size must be durable once
			f.Close()
			return nil, Recovered{}, err
		}
	}
	if _, err := f.Seek(goodSize, io.SeekStart); err != nil {
		f.Close()
		return nil, Recovered{}, err
	}
	w.f, w.w, w.size = f, bufio.NewWriterSize(f, 1<<20), goodSize
	return w, p.rec, nil
}

func listSegments(dir string) ([]uint64, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for _, de := range des {
		name := de.Name()
		if !strings.HasPrefix(name, segPrefix) || !strings.HasSuffix(name, segSuffix) {
			continue
		}
		seq, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(name, segPrefix), segSuffix), 10, 64)
		if err != nil {
			continue
		}
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	return seqs, nil
}

// maxRecordBytes bounds one record (a batch of entries is far smaller); a
// larger length in a header can only be damage.
const maxRecordBytes = 1 << 30

func isZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// restIsZero reports whether everything left in r is zero bytes.
func restIsZero(r *bufio.Reader) bool {
	buf := make([]byte, 64<<10)
	for {
		n, err := r.Read(buf)
		if !isZero(buf[:n]) {
			return false
		}
		if err != nil {
			return true
		}
	}
}

// replayer rebuilds the hard state and the log from WAL records.
type replayer struct {
	rec      Recovered
	base     uint64 // entries at or below base are covered by the snapshot
	snapIdx  uint64 // index of the snapshot loaded from disk (0 = none)
	maxIndex uint64 // highest entry index seen in the current segment
}

// replayFile reads one segment. It returns the byte offset just past the last
// good record. A torn record is accepted only at the end of the last segment.
func (p *replayer) replayFile(path string, last bool) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	var off int64
	hdr := make([]byte, walHeaderSize)
	// torn decides what a damaged or missing record at off means. If nothing
	// but zeros follows, nothing after it was ever written: in the newest
	// segment that is a torn final write (cut it); in an older segment it can
	// only be the preallocated end. Real data after damage is corruption.
	torn := func(what string, rest *bufio.Reader) (int64, error) {
		if !restIsZero(rest) {
			return off, fmt.Errorf("%w: %s at offset %d of %s, with data after it", ErrWALCorrupt, what, off, filepath.Base(path))
		}
		if last || what == "end of log" {
			return off, nil
		}
		return off, fmt.Errorf("%w: %s at offset %d of %s, which is not the newest segment", ErrWALCorrupt, what, off, filepath.Base(path))
	}
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			if err == io.EOF {
				return off, nil // clean end on a record boundary
			}
			return torn("partial header", r)
		}
		if isZero(hdr) {
			return torn("end of log", r) // preallocated space: nothing written here yet
		}
		crc := binary.BigEndian.Uint32(hdr[0:4])
		n := binary.BigEndian.Uint32(hdr[4:8])
		typ := hdr[8]
		if typ == 0 || int64(n) > maxRecordBytes {
			return torn("bad header", r)
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return torn("partial record", r)
		}
		h := crc32.New(crcTable)
		h.Write([]byte{typ})
		h.Write(payload)
		if h.Sum32() != crc {
			return torn("bad checksum", r)
		}
		if err := p.record(typ, payload); err != nil {
			return off, fmt.Errorf("%w (offset %d of %s)", err, off, filepath.Base(path))
		}
		off += int64(walHeaderSize) + int64(n)
	}
}

func (p *replayer) record(typ uint8, payload []byte) error {
	d := decoder{b: payload}
	switch typ {
	case recHardState:
		p.rec.HardState = HardState{Term: d.u64(), Vote: d.str()}
	case recEntry:
		e := d.entry()
		if d.err != nil {
			break
		}
		p.maxIndex = max(p.maxIndex, e.Index)
		if e.Index <= p.base {
			return nil // covered by the snapshot
		}
		pos := e.Index - p.base // 1-based position in Entries
		last := uint64(len(p.rec.Entries))
		if pos <= last {
			// An entry rewritten at an old index replaces that suffix.
			p.rec.Entries = p.rec.Entries[:pos-1]
		} else if pos != last+1 {
			return fmt.Errorf("%w: gap in log, index %d after %d", ErrWALCorrupt, e.Index, p.base+last)
		}
		p.rec.Entries = append(p.rec.Entries, e)
	case recTruncate:
		from := d.u64()
		switch {
		case from <= p.base:
			p.rec.Entries = nil
		case from-p.base-1 < uint64(len(p.rec.Entries)):
			p.rec.Entries = p.rec.Entries[:from-p.base-1]
		}
	case recSnapshot:
		idx := d.u64()
		_ = d.u64() // term
		if d.err == nil && idx > p.snapIdx {
			return fmt.Errorf("%w: the log was reset to snapshot %d, but the newest readable snapshot is %d", ErrWALCorrupt, idx, p.snapIdx)
		}
		// Everything before the reset is gone; the snapshot covers up to idx
		// and base (>= idx) still applies to what follows.
		p.rec.Entries = nil
	default:
		return fmt.Errorf("%w: unknown record type %d", ErrWALCorrupt, typ)
	}
	if d.err != nil {
		return fmt.Errorf("%w: bad record: %v", ErrWALCorrupt, d.err)
	}
	return nil
}

// createSegment starts a new segment file and makes it the active one. It
// begins with the current hard state, so older segments can be deleted
// without losing the term and vote.
func (w *WAL) createSegment(seq uint64) error {
	f, err := os.OpenFile(filepath.Join(w.dir, segName(seq)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if w.prealloc {
		if err := preallocate(f, w.segBytes); err != nil {
			f.Close()
			return err
		}
	}
	w.f, w.w, w.size = f, bufio.NewWriterSize(f, 1<<20), 0
	w.segs = append(w.segs, walSegment{seq: seq})
	if w.hs != (HardState{}) {
		if err := w.writeHardState(w.hs); err != nil {
			return err
		}
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	if w.doFsync {
		// A full fsync once, so the new (preallocated) size is durable; after
		// this, fdatasync is enough for every append.
		if err := w.f.Sync(); err != nil {
			return err
		}
		return syncDir(w.dir)
	}
	return nil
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
	w.size += int64(walHeaderSize + len(payload))
	return err
}

func (w *WAL) writeHardState(hs HardState) error {
	w.scratch.b = w.scratch.b[:0]
	w.scratch.u64(hs.Term)
	w.scratch.str(hs.Vote)
	w.hs = hs
	return w.writeRecord(recHardState, w.scratch.b)
}

// SaveHardState writes the term and vote and syncs immediately: a vote must be
// durable before the node replies to the candidate.
func (w *WAL) SaveHardState(hs HardState) error {
	if err := w.writeHardState(hs); err != nil {
		return err
	}
	return w.Sync()
}

// Append buffers entries. They are not durable until Sync returns.
func (w *WAL) Append(entries []Entry) error {
	seg := &w.segs[len(w.segs)-1]
	for _, e := range entries {
		w.scratch.b = w.scratch.b[:0]
		w.scratch.entry(e)
		if err := w.writeRecord(recEntry, w.scratch.b); err != nil {
			return err
		}
		seg.maxIndex = max(seg.maxIndex, e.Index)
	}
	return nil
}

// Truncate records that every entry with index >= from is gone.
func (w *WAL) Truncate(from uint64) error {
	w.scratch.b = w.scratch.b[:0]
	w.scratch.u64(from)
	return w.writeRecord(recTruncate, w.scratch.b)
}

// ResetToSnapshot records that the whole log was replaced by snapshot s (a
// follower installing the leader's snapshot). The snapshot file must already
// be durable: recovery refuses a reset to a snapshot it cannot find.
func (w *WAL) ResetToSnapshot(s Snapshot) error {
	w.scratch.b = w.scratch.b[:0]
	w.scratch.u64(s.Index)
	w.scratch.u64(s.Term)
	return w.writeRecord(recSnapshot, w.scratch.b)
}

// SaveSnapshot writes a snapshot file durably. It only touches its own file,
// so it may run on another goroutine while the WAL keeps appending.
func (w *WAL) SaveSnapshot(s Snapshot) error { return saveSnapshotFile(w.dir, s, w.doFsync) }

// Compact is called once a snapshot at index upTo is durable. It moves writing
// to a fresh segment (so the old one can go), deletes the oldest segments
// whose entries are all at or below upTo, and deletes old snapshot files.
func (w *WAL) Compact(upTo uint64) error {
	if w.segs[len(w.segs)-1].maxIndex > 0 {
		if err := w.roll(); err != nil {
			return err
		}
	}
	removed := false
	for len(w.segs) > 1 && w.segs[0].maxIndex <= upTo {
		if err := os.Remove(filepath.Join(w.dir, segName(w.segs[0].seq))); err != nil && !os.IsNotExist(err) {
			return err
		}
		w.segs = w.segs[1:]
		removed = true
	}
	if err := pruneSnapshots(w.dir); err != nil {
		return err
	}
	if removed && w.doFsync {
		return syncDir(w.dir)
	}
	return nil
}

// Segments returns how many segment files the WAL has (for tests and metrics).
func (w *WAL) Segments() int { return len(w.segs) }

func (w *WAL) flushSync() error {
	if err := w.w.Flush(); err != nil {
		return err
	}
	if !w.doFsync {
		return nil
	}
	if d := w.syncDelay.Load(); d > 0 {
		time.Sleep(time.Duration(d)) // experiments: a fail-slow disk
	}
	return dataSync(w.f)
}

// roll makes the active segment durable, closes it, and starts the next one.
func (w *WAL) roll() error {
	if err := w.flushSync(); err != nil {
		return err
	}
	if err := w.f.Close(); err != nil {
		return err
	}
	return w.createSegment(w.segs[len(w.segs)-1].seq + 1)
}

// Sync flushes buffered records and fsyncs the active segment. One Sync can
// cover many Append calls; that is "group commit", and it is the main reason
// a Raft log can keep up with thousands of writes per second on an ordinary
// disk. A full segment is rolled over afterwards.
func (w *WAL) Sync() error {
	if err := w.flushSync(); err != nil {
		return err
	}
	if w.size >= w.segBytes {
		return w.roll()
	}
	return nil
}

// Close flushes and closes the active segment.
func (w *WAL) Close() error {
	if err := w.flushSync(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}
