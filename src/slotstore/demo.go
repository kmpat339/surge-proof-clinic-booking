package slotstore

import (
	"fmt"
	"time"
)

// DefaultTypes are the appointment types used when none are given.
var DefaultTypes = []string{"covid-vaccine", "flu-shot"}

// DemoSlots builds sample slots: clinics x len(types) x perType slots, every
// 15 minutes from 9:00 UTC on Dec 14 2026, all open. Each type gets its own
// block of times, so two types never share a slot ID within a clinic.
// The API's in-memory store and the DynamoDB seed script both use it, so they
// produce the exact same IDs: clinic-1 .. clinic-N, slot IDs like "2026-12-14T09:00".
// Example: DemoSlots(3, DefaultTypes, 8) = 48 slots, DemoSlots(50, DefaultTypes, 10) = 1,000.
func DemoSlots(clinics int, types []string, perType int) []Slot {
	day := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	var slots []Slot
	for c := 1; c <= clinics; c++ {
		for t, apptType := range types {
			for i := 0; i < perType; i++ {
				start := day.Add(time.Duration(t*perType+i) * 15 * time.Minute) // type t gets times t*perType .. t*perType+perType-1
				slots = append(slots, Slot{
					ClinicID: fmt.Sprintf("clinic-%d", c),
					SlotID:   start.Format("2006-01-02T15:04"), // Go's layout for "YYYY-MM-DDTHH:MM"
					Type:     apptType,
					Start:    start,
					Status:   StatusOpen,
				})
			}
		}
	}
	return slots
}
