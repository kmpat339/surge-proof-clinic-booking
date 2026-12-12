package core

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func entries(from, to, term uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Index: i, Term: term, Data: []byte{byte(i)}})
	}
	return out
}

// Everything written and synced comes back after reopening.
func TestWALRoundTrip(t *testing.T) {
	dir := t.TempDir()
	w, rec, err := OpenWAL(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if rec.HardState.Term != 0 || len(rec.Entries) != 0 {
		t.Fatalf("fresh WAL not empty: %+v", rec)
	}
	must(t, w.SaveHardState(HardState{Term: 3, Vote: "n2"}))
	must(t, w.Append(entries(1, 5, 3)))
	must(t, w.Sync())
	must(t, w.Close())

	w, rec, err = OpenWAL(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close() // Windows cannot delete the temp dir while the file is open
	if rec.HardState != (HardState{Term: 3, Vote: "n2"}) {
		t.Fatalf("hard state = %+v", rec.HardState)
	}
	if len(rec.Entries) != 5 || rec.Entries[4].Index != 5 || !bytes.Equal(rec.Entries[4].Data, []byte{5}) {
		t.Fatalf("entries = %v", rec.Entries)
	}
}

// A follower that replaces a conflicting suffix recovers the replaced log.
func TestWALTruncateThenAppend(t *testing.T) {
	dir := t.TempDir()
	w, _, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 5, 1)))
	must(t, w.Truncate(3))              // drop 3, 4, 5 (they conflicted with the leader)
	must(t, w.Append(entries(3, 4, 2))) // the leader's entries for 3 and 4
	must(t, w.Close())

	w, rec, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(rec.Entries) != 4 {
		t.Fatalf("want 4 entries, got %v", rec.Entries)
	}
	if rec.Entries[1].Term != 1 || rec.Entries[2].Term != 2 || rec.Entries[3].Term != 2 {
		t.Fatalf("wrong terms after truncate: %v", rec.Entries)
	}
}

// A crash in the middle of the last write leaves a torn record. Recovery must
// drop it, keep everything before it, and keep appending correctly.
func TestWALTornTail(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openWAL(dir, false, DefaultSegmentBytes, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 3, 1)))
	must(t, w.Close())

	path := filepath.Join(dir, segName(0))
	info, _ := os.Stat(path)
	must(t, os.Truncate(path, info.Size()-3)) // cut the last record short

	w, rec, err := openWAL(dir, false, DefaultSegmentBytes, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Entries) != 2 {
		t.Fatalf("want 2 entries after torn tail, got %v", rec.Entries)
	}
	must(t, w.Append(entries(3, 3, 2)))
	must(t, w.Close())

	w, rec, err = openWAL(dir, false, DefaultSegmentBytes, false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(rec.Entries) != 3 || rec.Entries[2].Term != 2 {
		t.Fatalf("append after recovery failed: %v", rec.Entries)
	}
}

// Damage in the middle of the file is real corruption, not a crash: refuse to start.
func TestWALCorruptMiddle(t *testing.T) {
	dir := t.TempDir()
	w, _, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 3, 1)))
	must(t, w.Close())

	path := filepath.Join(dir, segName(0))
	b, _ := os.ReadFile(path)
	b[walHeaderSize+2] ^= 0xFF // flip a byte inside the first record's payload
	must(t, os.WriteFile(path, b, 0o644))

	if _, _, err := OpenWAL(dir, false); !errors.Is(err, ErrWALCorrupt) {
		t.Fatalf("want ErrWALCorrupt, got %v", err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Small segments: writing rolls over to new files, and recovery reads them all
// in order, including hard states written in different segments.
func TestWALSegmentsRollAndRecover(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openWAL(dir, false, 256, true)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.SaveHardState(HardState{Term: 1, Vote: "n1"}))
	for i := uint64(1); i <= 60; i++ {
		must(t, w.Append(entries(i, i, 1)))
		must(t, w.Sync())
		if i == 30 {
			must(t, w.SaveHardState(HardState{Term: 2, Vote: "n3"}))
		}
	}
	if w.Segments() < 5 {
		t.Fatalf("expected several segments, got %d", w.Segments())
	}
	must(t, w.Close())

	w, rec, err := openWAL(dir, false, 256, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if rec.HardState != (HardState{Term: 2, Vote: "n3"}) || len(rec.Entries) != 60 || rec.Entries[59].Index != 60 {
		t.Fatalf("recovered %+v with %d entries", rec.HardState, len(rec.Entries))
	}
}

// After a snapshot, old segments are deleted, and recovery starts from the
// snapshot plus the entries after it. The hard state survives deletion.
func TestWALCompactDeletesOldSegments(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openWAL(dir, false, 256, true)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.SaveHardState(HardState{Term: 4, Vote: "n2"}))
	for i := uint64(1); i <= 100; i++ {
		must(t, w.Append(entries(i, i, 4)))
		must(t, w.Sync())
	}
	before := w.Segments()
	must(t, w.SaveSnapshot(Snapshot{Index: 60, Term: 4, Data: []byte("state@60")}))
	must(t, w.Compact(60))
	if w.Segments() >= before {
		t.Fatalf("compaction kept all %d segments", before)
	}
	must(t, w.Append(entries(101, 102, 4)))
	must(t, w.Close())

	w, rec, err := openWAL(dir, false, 256, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if rec.Snapshot == nil || rec.Snapshot.Index != 60 || string(rec.Snapshot.Data) != "state@60" {
		t.Fatalf("snapshot = %+v", rec.Snapshot)
	}
	if rec.HardState != (HardState{Term: 4, Vote: "n2"}) {
		t.Fatalf("hard state lost: %+v", rec.HardState)
	}
	if len(rec.Entries) != 42 || rec.Entries[0].Index != 61 || rec.Entries[41].Index != 102 {
		t.Fatalf("entries after snapshot: %d, first %v", len(rec.Entries), rec.Entries[0])
	}
}

// Only a prefix of segments may be deleted. Here segment 1 holds entries 1-10
// of term 1, and segment 2 truncates 5-10 and writes 5-7 of term 2. A
// snapshot at 7 must not delete segment 2 alone: that would bring back the
// cancelled entries 8-10 of term 1 after a restart.
func TestWALCompactNeverResurrectsTruncatedEntries(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openWAL(dir, false, 1<<20, true)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 10, 1)))
	must(t, w.Sync())
	must(t, w.roll())
	must(t, w.Truncate(5))
	must(t, w.Append(entries(5, 7, 2)))
	must(t, w.Sync())
	must(t, w.SaveSnapshot(Snapshot{Index: 7, Term: 2}))
	must(t, w.Compact(7))
	must(t, w.Close())

	w, rec, err := openWAL(dir, false, 1<<20, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(rec.Entries) != 0 {
		t.Fatalf("cancelled entries came back: %v", rec.Entries)
	}
}

// A follower that installs the leader's snapshot drops its whole log, even
// entries above the snapshot (they may conflict with the leader's).
func TestWALResetToSnapshot(t *testing.T) {
	dir := t.TempDir()
	w, _, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 20, 1))) // stale entries from an old leader
	s := Snapshot{Index: 10, Term: 2, Data: []byte("leader state")}
	must(t, w.SaveSnapshot(s))
	must(t, w.ResetToSnapshot(s))
	must(t, w.Append(entries(11, 12, 2)))
	must(t, w.Close())

	w, rec, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if rec.Snapshot == nil || rec.Snapshot.Index != 10 {
		t.Fatalf("snapshot = %+v", rec.Snapshot)
	}
	if len(rec.Entries) != 2 || rec.Entries[0].Index != 11 || rec.Entries[0].Term != 2 {
		t.Fatalf("entries = %v", rec.Entries)
	}
}

// The WAL must never claim a reset to a snapshot that is not on disk.
func TestWALResetToMissingSnapshotIsCorrupt(t *testing.T) {
	dir := t.TempDir()
	w, _, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.ResetToSnapshot(Snapshot{Index: 10, Term: 2}))
	must(t, w.Close())
	if _, _, err := OpenWAL(dir, false); !errors.Is(err, ErrWALCorrupt) {
		t.Fatalf("want ErrWALCorrupt, got %v", err)
	}
}

// A torn record can only be at the end of the newest segment.
func TestWALTornOlderSegmentIsCorrupt(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openWAL(dir, false, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 3, 1)))
	must(t, w.Sync())
	must(t, w.roll())
	must(t, w.Append(entries(4, 5, 1)))
	must(t, w.Close())
	path := filepath.Join(dir, segName(0))
	info, _ := os.Stat(path)
	must(t, os.Truncate(path, info.Size()-3))
	if _, _, err := openWAL(dir, false, 1<<20, false); !errors.Is(err, ErrWALCorrupt) {
		t.Fatalf("want ErrWALCorrupt, got %v", err)
	}
}

// The single-file WAL of earlier versions is still read.
func TestWALReadsLegacyFile(t *testing.T) {
	dir := t.TempDir()
	w, _, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 4, 1)))
	must(t, w.Close())
	must(t, os.Rename(filepath.Join(dir, segName(0)), filepath.Join(dir, legacyWALName)))
	w, rec, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(rec.Entries) != 4 {
		t.Fatalf("entries = %v", rec.Entries)
	}
}

// A damaged newest snapshot falls back to the older one; only snapshotsKept
// files are kept; leftover temp files are removed.
func TestSnapshotFiles(t *testing.T) {
	dir := t.TempDir()
	for _, i := range []uint64{5, 9, 12} {
		must(t, saveSnapshotFile(dir, Snapshot{Index: i, Term: 1, Data: []byte{byte(i)}}, false))
	}
	must(t, pruneSnapshots(dir))
	names, _ := snapshotFiles(dir)
	if len(names) != snapshotsKept || names[0] != snapName(12) {
		t.Fatalf("files after prune: %v", names)
	}
	b, _ := os.ReadFile(filepath.Join(dir, snapName(12)))
	b[len(b)-1] ^= 0xFF
	must(t, os.WriteFile(filepath.Join(dir, snapName(12)), b, 0o644))
	must(t, os.WriteFile(filepath.Join(dir, snapName(20)+".tmp"), []byte("half"), 0o644))
	s, err := loadNewestSnapshot(dir)
	if err != nil || s == nil || s.Index != 9 {
		t.Fatalf("got %+v, %v; want snapshot 9", s, err)
	}
	if _, err := os.Stat(filepath.Join(dir, snapName(20)+".tmp")); !os.IsNotExist(err) {
		t.Fatal("temp file not removed")
	}
}

// With preallocation, a crash mid-write leaves part of the last record and
// zeros after it (the rest was never written). Recovery cuts it, keeps the
// segment preallocated, and appends after it.
func TestWALPreallocatedTornTail(t *testing.T) {
	if !canPreallocate {
		t.Skip("no preallocation on this OS")
	}
	dir := t.TempDir()
	const seg = 1 << 20
	w, _, err := openWAL(dir, false, seg, true)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 3, 1)))
	must(t, w.Sync())
	end := w.size
	must(t, w.Close())
	path := filepath.Join(dir, segName(0))
	if info, _ := os.Stat(path); info.Size() != seg {
		t.Skipf("filesystem did not preallocate (size %d)", info.Size())
	}
	b, _ := os.ReadFile(path)
	for i := end - 4; i < end; i++ {
		b[i] = 0 // the last bytes of record 3 never reached the disk
	}
	must(t, os.WriteFile(path, b, 0o644))

	w, rec, err := openWAL(dir, false, seg, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Entries) != 2 {
		t.Fatalf("want 2 entries after the torn write, got %v", rec.Entries)
	}
	must(t, w.Append(entries(3, 4, 2)))
	must(t, w.Close())
	if info, _ := os.Stat(path); info.Size() != seg {
		t.Fatalf("segment no longer preallocated: %d bytes", info.Size())
	}
	w, rec, err = openWAL(dir, false, seg, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(rec.Entries) != 4 || rec.Entries[3].Term != 2 {
		t.Fatalf("entries = %v", rec.Entries)
	}
}

// Damage followed by real records is corruption even in a preallocated
// segment: the zeros at the end must not hide it.
func TestWALPreallocatedCorruptMiddle(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openWAL(dir, false, 1<<20, true)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 3, 1)))
	must(t, w.Close())
	path := filepath.Join(dir, segName(0))
	b, _ := os.ReadFile(path)
	b[walHeaderSize+2] ^= 0xFF
	must(t, os.WriteFile(path, b, 0o644))
	if _, _, err := openWAL(dir, false, 1<<20, true); !errors.Is(err, ErrWALCorrupt) {
		t.Fatalf("want ErrWALCorrupt, got %v", err)
	}
}

// BenchmarkWALAppendSync measures one durable group commit: a 4 KB batch
// appended and synced, with and without preallocated segments (on Linux the
// preallocated case uses fdatasync with no size change). Run with:
//
//	go test ./raft/core/ -run x -bench WALAppendSync -benchtime 2000x
func BenchmarkWALAppendSync(b *testing.B) {
	for _, pre := range []bool{false, true} {
		b.Run(fmt.Sprintf("prealloc=%v", pre), func(b *testing.B) {
			w, _, err := openWAL(b.TempDir(), true, DefaultSegmentBytes, pre)
			if err != nil {
				b.Fatal(err)
			}
			defer w.Close()
			e := []Entry{{Term: 1, Data: make([]byte, 4096)}}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				e[0].Index = uint64(i + 1)
				if err := w.Append(e); err != nil {
					b.Fatal(err)
				}
				if err := w.Sync(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
