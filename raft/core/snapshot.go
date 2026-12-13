package core

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

// Snapshot files. Each is written to a temporary name, fsynced, then renamed,
// so a crash leaves either the complete old set or the complete new file;
// never a half-written snapshot under a real name.
//
//	file = magic(8) | index(8) | term(8) | crc32c(data)(4) | len(8) | data
//
// Names carry the index in fixed-width hex, so sorting names sorts by index.

const (
	snapMagic      = "RAFTSNP1"
	snapHeaderSize = 8 + 8 + 8 + 4 + 8
	snapPrefix     = "snap-"
	snapSuffix     = ".snap"
	// snapshotsKept is how many snapshot files stay on disk. One older file
	// is kept in case the newest turns out to be unreadable.
	snapshotsKept = 2
)

// ErrSnapshotCorrupt means no snapshot file on disk could be read.
var ErrSnapshotCorrupt = errors.New("core: snapshot corrupt")

func snapName(index uint64) string { return fmt.Sprintf("%s%016x%s", snapPrefix, index, snapSuffix) }

// saveSnapshotFile writes s durably into dir.
func saveSnapshotFile(dir string, s Snapshot, doFsync bool) error {
	final := filepath.Join(dir, snapName(s.Index))
	tmp := final + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	hdr := make([]byte, 0, snapHeaderSize)
	hdr = append(hdr, snapMagic...)
	hdr = binary.BigEndian.AppendUint64(hdr, s.Index)
	hdr = binary.BigEndian.AppendUint64(hdr, s.Term)
	hdr = binary.BigEndian.AppendUint32(hdr, crc32.Checksum(s.Data, crcTable))
	hdr = binary.BigEndian.AppendUint64(hdr, uint64(len(s.Data)))
	if _, err := f.Write(hdr); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(s.Data); err != nil {
		f.Close()
		return err
	}
	if doFsync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	if doFsync {
		return syncDir(dir)
	}
	return nil
}

func readSnapshotFile(path string) (*Snapshot, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) < snapHeaderSize || string(b[:8]) != snapMagic {
		return nil, fmt.Errorf("%w: %s: bad header", ErrSnapshotCorrupt, filepath.Base(path))
	}
	s := &Snapshot{Index: binary.BigEndian.Uint64(b[8:16]), Term: binary.BigEndian.Uint64(b[16:24])}
	crc := binary.BigEndian.Uint32(b[24:28])
	n := binary.BigEndian.Uint64(b[28:36])
	if n != uint64(len(b)-snapHeaderSize) {
		return nil, fmt.Errorf("%w: %s: length %d, file has %d", ErrSnapshotCorrupt, filepath.Base(path), n, len(b)-snapHeaderSize)
	}
	s.Data = b[snapHeaderSize:]
	if crc32.Checksum(s.Data, crcTable) != crc {
		return nil, fmt.Errorf("%w: %s: bad checksum", ErrSnapshotCorrupt, filepath.Base(path))
	}
	return s, nil
}

// snapshotFiles lists snapshot file names in dir, newest first.
func snapshotFiles(dir string) ([]string, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, de := range des {
		name := de.Name()
		if strings.HasPrefix(name, snapPrefix) && strings.HasSuffix(name, snapSuffix) {
			names = append(names, name)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(names)))
	return names, nil
}

// loadNewestSnapshot returns the newest readable snapshot in dir (nil if there
// are none) and removes leftover temporary files from interrupted writes.
func loadNewestSnapshot(dir string) (*Snapshot, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, de := range des {
		if strings.HasPrefix(de.Name(), snapPrefix) && strings.HasSuffix(de.Name(), ".tmp") {
			os.Remove(filepath.Join(dir, de.Name()))
		}
	}
	names, err := snapshotFiles(dir)
	if err != nil {
		return nil, err
	}
	var firstErr error
	for _, name := range names {
		s, err := readSnapshotFile(filepath.Join(dir, name))
		if err == nil {
			// An older snapshot is only safe if the WAL still has every entry
			// after it; replay checks that and fails on a gap.
			return s, nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	return nil, firstErr
}

// pruneSnapshots deletes all but the newest snapshotsKept snapshot files.
func pruneSnapshots(dir string) error {
	names, err := snapshotFiles(dir)
	if err != nil {
		return err
	}
	for i := snapshotsKept; i < len(names); i++ {
		if err := os.Remove(filepath.Join(dir, names[i])); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// syncDir makes file creations, renames and deletions in dir durable. Windows
// cannot fsync a directory (and does not need to for NTFS metadata), so it is
// a no-op there.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
