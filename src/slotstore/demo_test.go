package slotstore

import "testing"

// Every slot ID is unique within its clinic, whatever the number of types, and
// the total is clinics x types x perType.
func TestDemoSlotsUniqueIDs(t *testing.T) {
	types := []string{"covid-vaccine", "flu-shot", "checkup"}
	slots := DemoSlots(2, types, 100) // 100 per type also runs past midnight
	if len(slots) != 2*3*100 {
		t.Fatalf("got %d slots, want 600", len(slots))
	}
	seen := map[string]bool{}
	for _, s := range slots {
		k := s.ClinicID + "/" + s.SlotID
		if seen[k] {
			t.Fatalf("duplicate slot %s", k)
		}
		seen[k] = true
	}
}
