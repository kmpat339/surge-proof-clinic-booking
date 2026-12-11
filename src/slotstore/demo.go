package slotstore

import (
	"fmt"
	"time"
)

// DemoSlots builds sample slots: clinics x 2 types (covid-vaccine, flu-shot),
// perType slots each, every 15 minutes from 9:00 UTC on Dec 14 2026. All open.
// The API's in-memory store and the DynamoDB seed script both use it, so they
// produce the exact same IDs: clinic-1 .. clinic-N, slot IDs like "2026-12-14T09:00".
// Example: DemoSlots(3, 8) = 48 slots, DemoSlots(50, 10) = 1,000 slots.
func DemoSlots(clinics, perType int) []Slot {
	day := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	var slots []Slot
	for c := 1; c <= clinics; c++ {
		for t, apptType := range []string{"covid-vaccine", "flu-shot"} {
			for i := 0; i < perType; i++ {
				start := day.Add(time.Duration(t*perType+i) * 15 * time.Minute) // types get different times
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
