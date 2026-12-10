package core

import (
	"bytes"
	"errors"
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
	w, _, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	must(t, w.Append(entries(1, 3, 1)))
	must(t, w.Close())

	path := filepath.Join(dir, walFileName)
	info, _ := os.Stat(path)
	must(t, os.Truncate(path, info.Size()-3)) // cut the last record short

	w, rec, err := OpenWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Entries) != 2 {
		t.Fatalf("want 2 entries after torn tail, got %v", rec.Entries)
	}
	must(t, w.Append(entries(3, 3, 2)))
	must(t, w.Close())

	w, rec, err = OpenWAL(dir, false)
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

	path := filepath.Join(dir, walFileName)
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
