// Command check reads one load-test run's history log (the "diary" Locust
// writes: one JSON line per request) and reports whether any slot went to more
// than one patient. Used after every E2 run, and E5 runs too.
//
//	go run ./src/check results/local/E2-naive-20261211T180012Z
//	go run ./src/check -table clinic-slots results/local/E2-naive-...          # + check the AWS table
//	go run ./src/check -table e2-local -endpoint http://localhost:8001 results/local/...
//
// It counts, per slot:
//   - winners: different patients told "you got it" (hold ok) while another
//     patient's hold on that slot was still live. Each extra one is a double hold,
//     E2's main number. A hold stays live until its release, its expiry, or forever
//     once confirmed, so a patient who legally takes a slot someone released or
//     let expire is not counted. A patient's retries count once.
//   - confirms: different patients whose booking succeeded (confirm ok). More than
//     one is a real double-booking and must never happen.
//
// With -table it also looks up every confirmed booking in DynamoDB: a patient told
// "booked" whose slot isn't booked by them in the table is a lost booking. Run it
// before the next seed, since seeding wipes the table.
//
// It prints a summary and saves check.json in the run folder. Exit codes:
// 0 = fine (double holds are what E2 measures, not a failure), 1 = a real
// double-booking or a lost booking, 2 = the check itself couldn't run.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/dynamostore"
)

// line is one history entry. Only the fields the check needs; the rest are ignored.
type line struct {
	Op      string `json:"op"` // list, hold, confirm, release
	Clinic  string `json:"clinic"`
	Slot    string `json:"slot"`
	Patient string `json:"patient"`
	Outcome string `json:"outcome"`    // ok, slot_taken, hold_expired, unknown, ...
	Start   int64  `json:"start"`      // unix ns, when the client sent it
	End     int64  `json:"end"`        // unix ns, when the client got the answer
	Expires int64  `json:"expires_at"` // unix ns, the hold's expiry (hold ok only)
}

// result is what the check found. It is printed and saved as check.json.
type result struct {
	Run   string `json:"run"`
	Lines int    `json:"lines"`
	Files int    `json:"files"`

	HoldOutcomes     map[string]int `json:"hold_outcomes"`     // e.g. {"ok": 19, "slot_taken": 59801}
	SlotsHeld        int            `json:"slots_held"`        // slots with at least one winner
	WinnersPerSlot   map[int]int    `json:"winners_per_slot"`  // e.g. {1: 4, 2: 3, 3: 3} = 4 slots had 1 winner, ...
	ExtraWinners     int            `json:"extra_winners"`     // sum over slots of (winners - 1)
	DoubleHeldSlots  int            `json:"double_held_slots"` // slots with 2+ winners
	ConfirmOutcomes  map[string]int `json:"confirm_outcomes"`  // e.g. {"ok": 10, "hold_expired": 9}
	ReleaseOutcomes  map[string]int `json:"release_outcomes"`  // e.g. {"ok": 3}
	SlotsBooked      int            `json:"slots_booked"`      // slots with at least one confirm ok
	DoubleBookedSlot int            `json:"double_booked_slots"`

	TableChecked bool     `json:"table_checked"`
	LostBookings []string `json:"lost_bookings"` // "clinic/slot patient (table: status, held_by)"

	confirmed map[string][]string // slot key -> patients with confirm ok (not saved)
}

func main() {
	table := flag.String("table", "", "also look up confirmed bookings in this DynamoDB table")
	endpoint := flag.String("endpoint", "", "DynamoDB Local URL; empty = real AWS")
	flag.Parse()
	if flag.NArg() != 1 {
		die("usage: check [-table T] [-endpoint URL] <run folder>")
	}
	runDir := flag.Arg(0)

	lines, files, err := readHistory(runDir)
	if err != nil {
		die(err)
	}
	r := summarize(lines)
	r.Run, r.Lines, r.Files = filepath.Base(runDir), len(lines), files

	if *table != "" {
		ctx := context.Background()
		db, err := dynamostore.NewClient(ctx, *endpoint)
		if err != nil {
			die(err)
		}
		r.TableChecked = true
		r.LostBookings, err = lostBookings(ctx, r.confirmed, dynamoLookup(db, *table))
		if err != nil {
			die("table check: ", err)
		}
	}

	printSummary(r)
	out, _ := json.MarshalIndent(r, "", "  ")
	if err := os.WriteFile(filepath.Join(runDir, "check.json"), append(out, '\n'), 0o644); err != nil {
		die(err)
	}

	if r.DoubleBookedSlot > 0 || len(r.LostBookings) > 0 {
		os.Exit(1) // a real correctness failure
	}
}

// die reports that the check itself couldn't run and exits with 2, so a script
// can tell it apart from exit 1 (a real correctness failure).
func die(v ...any) {
	log.Print(v...)
	os.Exit(2)
}

// readHistory reads every .jsonl file in <dir>/history (or <dir> itself if it has
// no history folder). Locust writes one file per worker process.
// Output: all lines, how many files, or an error (also for a bad line).
func readHistory(dir string) ([]line, int, error) {
	paths, _ := filepath.Glob(filepath.Join(dir, "history", "*.jsonl"))
	if len(paths) == 0 {
		paths, _ = filepath.Glob(filepath.Join(dir, "*.jsonl"))
	}
	if len(paths) == 0 {
		return nil, 0, fmt.Errorf("no history .jsonl files in %s or %s/history", dir, dir)
	}

	var lines []line
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			return nil, 0, err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1024*1024), 1024*1024) // allow long lines (list results can be big)
		for n := 1; sc.Scan(); n++ {
			if strings.TrimSpace(sc.Text()) == "" {
				continue
			}
			var l line
			if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
				f.Close()
				return nil, 0, fmt.Errorf("%s line %d: %w", p, n, err)
			}
			lines = append(lines, l)
		}
		f.Close()
		if err := sc.Err(); err != nil {
			return nil, 0, err
		}
	}
	return lines, len(paths), nil
}

// hold is one successful hold, and how long it stayed live.
type hold struct {
	patient     string
	start, live int64 // unix ns: when it was asked for, and when it stopped being live
}

// forever marks a hold that was confirmed: a booked slot stays taken.
const forever = int64(1) << 62

// defaultHold is used when a history line has no expires_at (5 minutes, in ns).
const defaultHold = int64(5 * 60 * 1e9)

// summarize counts outcomes and, per slot, the double holds and double-bookings.
func summarize(lines []line) result {
	r := result{
		HoldOutcomes:    map[string]int{},
		ConfirmOutcomes: map[string]int{},
		ReleaseOutcomes: map[string]int{},
		WinnersPerSlot:  map[int]int{},
		confirmed:       map[string][]string{},
	}
	holds := map[string][]hold{}                // slot key -> successful holds
	releases := map[string]map[string][]int64{} // slot key -> patient -> end times of release ok
	confirms := map[string]map[string]int64{}   // slot key -> patient -> earliest confirm ok start

	for _, l := range lines {
		k := l.Clinic + "/" + l.Slot
		switch l.Op {
		case "hold":
			r.HoldOutcomes[l.Outcome]++
			if l.Outcome == "ok" {
				live := l.Expires
				if live == 0 {
					live = l.Start + defaultHold
				}
				holds[k] = append(holds[k], hold{patient: l.Patient, start: l.Start, live: live})
			}
		case "confirm":
			r.ConfirmOutcomes[l.Outcome]++
			if l.Outcome == "ok" {
				if confirms[k] == nil {
					confirms[k] = map[string]int64{}
				}
				if t, seen := confirms[k][l.Patient]; !seen || l.Start < t {
					confirms[k][l.Patient] = l.Start
				}
			}
		case "release":
			r.ReleaseOutcomes[l.Outcome]++
			if l.Outcome == "ok" {
				if releases[k] == nil {
					releases[k] = map[string][]int64{}
				}
				releases[k][l.Patient] = append(releases[k][l.Patient], l.End)
			}
		}
	}

	for k, hs := range holds {
		// cut each hold short at its patient's first release after it, and make it
		// live forever if its patient confirmed this slot after taking it
		for i := range hs {
			h := &hs[i]
			for _, rel := range releases[k][h.patient] {
				if rel >= h.start && rel < h.live {
					h.live = rel
				}
			}
			if t, ok := confirms[k][h.patient]; ok && t >= h.start {
				h.live = forever
			}
		}

		// in time order, a hold is a double hold if it started while a DIFFERENT
		// patient's earlier hold on this slot was still live
		sort.Slice(hs, func(i, j int) bool { return hs[i].start < hs[j].start })
		extra := map[string]bool{} // patients counted as extra winners (a patient counts once)
		for i, h := range hs {
			for _, e := range hs[:i] { // only holds that started earlier
				if e.patient != h.patient && h.start < e.live {
					extra[h.patient] = true
					break
				}
			}
		}
		r.SlotsHeld++
		r.WinnersPerSlot[1+len(extra)]++
		r.ExtraWinners += len(extra)
		if len(extra) > 0 {
			r.DoubleHeldSlots++
		}
	}

	for k, patients := range confirms {
		r.SlotsBooked++
		if len(patients) > 1 {
			r.DoubleBookedSlot++
		}
		for p := range patients {
			r.confirmed[k] = append(r.confirmed[k], p)
		}
		sort.Strings(r.confirmed[k]) // stable order for output and tests
	}
	return r
}

// lookupFunc returns a slot's status and owner from the store, or found=false.
type lookupFunc func(ctx context.Context, clinic, slot string) (status, heldBy string, found bool, err error)

// lostBookings checks every confirmed booking against the store: each patient
// told "booked" must own that slot as status booked.
// Output: one line per lost booking (sorted), or an error from the store.
func lostBookings(ctx context.Context, confirmed map[string][]string, lookup lookupFunc) ([]string, error) {
	lost := []string{} // empty, not nil, so check.json shows []
	var (
		mu       sync.Mutex                // guards lost and firstErr
		firstErr error                     // the first lookup error, if any
		wg       sync.WaitGroup            // waits for every lookup
		slots    = make(chan struct{}, 20) // at most 20 lookups at once: one by one took ~1 s each from a laptop
	)
	for k, patients := range confirmed {
		wg.Add(1)
		slots <- struct{}{} // take a turn (blocks while 20 are running)
		go func(k string, patients []string) {
			defer wg.Done()
			defer func() { <-slots }() // give the turn back
			clinic, slot, _ := strings.Cut(k, "/")
			status, heldBy, found, err := lookup(ctx, clinic, slot)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			for _, p := range patients {
				if !found || status != "booked" || heldBy != p {
					lost = append(lost, fmt.Sprintf("%s %s (table: found=%v status=%q held_by=%q)", k, p, found, status, heldBy))
				}
			}
		}(k, patients)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	sort.Strings(lost) // goroutines finish in any order; sorting keeps check.json stable
	return lost, nil
}

// dynamoLookup reads one slot straight from DynamoDB (strongly consistent, so it
// sees every write that finished before the check started).
func dynamoLookup(db *dynamodb.Client, table string) lookupFunc {
	return func(ctx context.Context, clinic, slot string) (string, string, bool, error) {
		out, err := db.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(table),
			Key: map[string]types.AttributeValue{
				"clinic_id": &types.AttributeValueMemberS{Value: clinic},
				"slot_id":   &types.AttributeValueMemberS{Value: slot},
			},
			ConsistentRead: aws.Bool(true),
		})
		if err != nil {
			var missing *types.ResourceNotFoundException
			if errors.As(err, &missing) {
				return "", "", false, fmt.Errorf("table %s doesn't exist", table)
			}
			return "", "", false, err
		}
		if len(out.Item) == 0 {
			return "", "", false, nil
		}
		get := func(name string) string { // read a string attribute, or ""
			if v, ok := out.Item[name].(*types.AttributeValueMemberS); ok {
				return v.Value
			}
			return ""
		}
		return get("status"), get("held_by"), true, nil
	}
}

// printSummary prints the result in a few lines.
func printSummary(r result) {
	fmt.Printf("run: %s  (%d history lines, %d files)\n\n", r.Run, r.Lines, r.Files)

	fmt.Printf("holds      %s\n", outcomes(r.HoldOutcomes))
	var parts []string
	for _, n := range sortedKeys(r.WinnersPerSlot) {
		parts = append(parts, fmt.Sprintf("%d with %d winner(s)", r.WinnersPerSlot[n], n))
	}
	fmt.Printf("           %d slots held: %s  → %d extra winners\n", r.SlotsHeld, strings.Join(parts, ", "), r.ExtraWinners)

	fmt.Printf("confirms   %s\n", outcomes(r.ConfirmOutcomes))
	fmt.Printf("           %d slots booked, double-booked slots (2+ confirms): %d\n", r.SlotsBooked, r.DoubleBookedSlot)
	fmt.Printf("releases   %s\n", outcomes(r.ReleaseOutcomes))

	if r.TableChecked {
		fmt.Printf("table      %d confirmed bookings checked, %d lost\n", countConfirmed(r.confirmed), len(r.LostBookings))
		for _, l := range r.LostBookings {
			fmt.Printf("           LOST: %s\n", l)
		}
	}

	fmt.Println()
	switch {
	case r.DoubleBookedSlot > 0 || len(r.LostBookings) > 0:
		fmt.Println("RESULT: FAIL, a slot was really booked twice or a booking was lost")
	case r.ExtraWinners > 0:
		fmt.Printf("RESULT: %d patients were told they got a slot someone else also held\n", r.ExtraWinners)
	default:
		fmt.Println("RESULT: every slot went to exactly one patient")
	}
}

// outcomes formats {"ok": 19, "slot_taken": 5} as "ok 19 · slot_taken 5", sorted by name.
func outcomes(m map[string]int) string {
	if len(m) == 0 {
		return "none"
	}
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	var parts []string
	for _, k := range names {
		parts = append(parts, fmt.Sprintf("%s %d", k, m[k]))
	}
	return strings.Join(parts, " · ")
}

// sortedKeys returns a map's int keys from small to large.
func sortedKeys(m map[int]int) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	return keys
}

// countConfirmed counts (slot, patient) bookings.
func countConfirmed(m map[string][]string) int {
	n := 0
	for _, ps := range m {
		n += len(ps)
	}
	return n
}
