// Package loadgen drives a slot store with the E1/E6 workloads and measures
// throughput and latency. It works against any slotstore.Store, so the Raft
// store, Khush's DynamoDB store and the booking API face the identical load.
package loadgen

import (
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// Workload names.
const (
	Spread       = "spread"       // many clinics: load spreads over many keys/partitions
	Concentrated = "concentrated" // one clinic: every write goes to one DynamoDB partition key
	HotSlot      = "hotslot"      // one slot: everyone races for it, all but one are rejected
	// Demo is the team's shared demo data (slotstore.DemoSlots): clinics
	// "clinic-1".., slot IDs like "2026-12-14T09:00", covid-vaccine and
	// flu-shot. Seeding it lets the booking API's smoke test run on Raft.
	Demo = "demo"
)

// Op kinds in a mix.
const (
	OpBrowse  = "browse"
	OpHold    = "hold"
	OpConfirm = "confirm"
	OpRelease = "release"
)

// ApptType is the appointment type every generated slot has.
const ApptType = "covid-vaccine"

// Dataset is the set of slots a run uses. It is fully determined by its
// fields, so "seed" and "run" (and every load-generator machine) agree on the
// IDs without talking to each other.
type Dataset struct {
	RunID          string // prefix that keeps runs from colliding with earlier data
	Workload       string
	Clinics        int
	SlotsPerClinic int
}

// DefaultDataset returns the proposal's sizes for a workload.
func DefaultDataset(workload, runID string) (Dataset, error) {
	d := Dataset{RunID: runID, Workload: workload}
	switch workload {
	case Spread:
		d.Clinics, d.SlotsPerClinic = 100, 100
	case Concentrated:
		// One clinic, sized so it does not sell out during a full step-load run
		// (about 3k holds/s x several minutes). A sold-out clinic turns the run
		// into a measurement of cheap rejections instead of writes.
		d.Clinics, d.SlotsPerClinic = 1, 200000
	case HotSlot:
		d.Clinics, d.SlotsPerClinic = 1, 1
	case Demo:
		d.Clinics, d.SlotsPerClinic = 3, 8 // the API's default demo size (SlotsPerClinic is per type)
	default:
		return d, fmt.Errorf("unknown workload %q (want %s, %s, %s or %s)", workload, Spread, Concentrated, HotSlot, Demo)
	}
	return d, nil
}

// ClinicID is the i-th clinic's ID.
func (d Dataset) ClinicID(i int) string {
	if d.Workload == Demo {
		return fmt.Sprintf("clinic-%d", i+1)
	}
	return fmt.Sprintf("%s-c%03d", d.RunID, i)
}

// SlotID is the j-th slot's ID (sortable).
func (d Dataset) SlotID(j int) string {
	if d.Workload == Demo {
		// slotstore.DemoSlots: one slot every 15 minutes from 9:00 on Dec 14,
		// covid-vaccine first, then flu-shot.
		return demoDay.Add(time.Duration(j) * 15 * time.Minute).Format("2006-01-02T15:04")
	}
	return fmt.Sprintf("s%05d", j)
}

var demoDay = time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

// slotsPerClinic is how many slots each clinic really has (demo clinics have
// SlotsPerClinic of each default type).
func (d Dataset) slotsPerClinic() int {
	if d.Workload == Demo {
		return len(slotstore.DefaultTypes) * d.SlotsPerClinic
	}
	return d.SlotsPerClinic
}

// Size is the total number of slots.
func (d Dataset) Size() int { return d.Clinics * d.slotsPerClinic() }

// Slots lists every slot, for seeding.
func (d Dataset) Slots() []slotstore.Slot {
	if d.Workload == Demo {
		return slotstore.DemoSlots(d.Clinics, slotstore.DefaultTypes, d.SlotsPerClinic)
	}
	day := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	out := make([]slotstore.Slot, 0, d.Size())
	for c := 0; c < d.Clinics; c++ {
		for s := 0; s < d.SlotsPerClinic; s++ {
			out = append(out, slotstore.Slot{ClinicID: d.ClinicID(c), SlotID: d.SlotID(s), Type: ApptType,
				Start: day.Add(time.Duration(s%32) * 15 * time.Minute), Status: slotstore.StatusOpen})
		}
	}
	return out
}

// pick returns a random clinic and slot.
func (d Dataset) pick(rng *rand.Rand) (clinic, slot string) {
	return d.ClinicID(rng.Intn(d.Clinics)), d.SlotID(rng.Intn(d.slotsPerClinic()))
}

// Mix is the share of each op kind.
type Mix struct{ Browse, Hold, Confirm, Release int }

// DefaultMix is the proposal's mix for each workload.
func DefaultMix(workload string) Mix {
	switch workload {
	case Concentrated:
		// Browsing a 20,000-slot clinic would dominate the cost (the cache
		// serves lists in the real system); this workload is about writes.
		return Mix{Hold: 60, Confirm: 30, Release: 10}
	case HotSlot:
		return Mix{Hold: 100}
	}
	return Mix{Browse: 70, Hold: 15, Confirm: 10, Release: 5} // proposal §5.4
}

// ParseMix parses "browse=70,hold=15,confirm=10,release=5".
func ParseMix(s string) (Mix, error) {
	var m Mix
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		n, err := strconv.Atoi(v)
		if !ok || err != nil || n < 0 {
			return m, fmt.Errorf("bad mix entry %q", part)
		}
		switch k {
		case OpBrowse:
			m.Browse = n
		case OpHold:
			m.Hold = n
		case OpConfirm:
			m.Confirm = n
		case OpRelease:
			m.Release = n
		default:
			return m, fmt.Errorf("unknown op %q in mix", k)
		}
	}
	if m.Browse+m.Hold+m.Confirm+m.Release == 0 {
		return m, fmt.Errorf("mix %q is empty", s)
	}
	return m, nil
}

func (m Mix) String() string {
	return fmt.Sprintf("browse=%d,hold=%d,confirm=%d,release=%d", m.Browse, m.Hold, m.Confirm, m.Release)
}

func (m Mix) pick(rng *rand.Rand) string {
	n := rng.Intn(m.Browse + m.Hold + m.Confirm + m.Release)
	switch {
	case n < m.Browse:
		return OpBrowse
	case n < m.Browse+m.Hold:
		return OpHold
	case n < m.Browse+m.Hold+m.Confirm:
		return OpConfirm
	}
	return OpRelease
}
