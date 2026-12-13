package loadgen

import (
	"fmt"
	"io"
)

// CostModel prices a run, so E6 can compare stores on dollars as well as
// speed. A self-run store (Raft on EC2) costs PerHour whatever it does;
// a pay-per-request store (DynamoDB on-demand) costs per write and read.
// Both can be set (e.g. Aurora: instances per hour, plus I/O per request).
type CostModel struct {
	PerHour      float64 // USD per hour for the machines that serve the store
	PerMWrites   float64 // USD per million writes (hold, confirm and release attempts)
	PerMReads    float64 // USD per million read units
	ReadsPerList float64 // read units one list costs (default 1)
	WindowHours  float64 // length of a vaccine-release window, for the window cost
}

// StageCost is the price of one stage.
type StageCost struct {
	Stage            int
	Label            string
	Seconds          float64
	Writes, Lists    int
	Cost             float64 // USD for this stage
	PerMBookings     float64 // USD per million successful bookings (0 if none)
	WindowAtLoad     float64 // USD for a WindowHours window at this stage's load
	WindowIdle       float64 // USD for a WindowHours window with no traffic
	BookingsPerDolar float64 `json:"BookingsPerDollar"`
}

// Price computes the cost of each stage of a report.
func Price(r Report, m CostModel) []StageCost {
	if m.ReadsPerList == 0 {
		m.ReadsPerList = 1
	}
	var out []StageCost
	for _, s := range r.Stages {
		c := StageCost{Stage: s.Stage, Label: s.Label, Seconds: s.Seconds}
		for name, op := range s.Ops {
			n := 0
			for outcome, v := range op.Outcomes {
				if outcome != OutOverload { // never sent (open loop): costs nothing
					n += v
				}
			}
			if name == OpBrowse {
				c.Lists += n
			} else {
				c.Writes += n
			}
		}
		perSec := func(n int) float64 {
			if s.Seconds <= 0 {
				return 0
			}
			return float64(n) / s.Seconds
		}
		requestCost := func(writes, lists float64) float64 {
			return writes*m.PerMWrites/1e6 + lists*m.ReadsPerList*m.PerMReads/1e6
		}
		c.Cost = m.PerHour*s.Seconds/3600 + requestCost(float64(c.Writes), float64(c.Lists))
		if s.Bookings > 0 {
			c.PerMBookings = c.Cost / float64(s.Bookings) * 1e6
			c.BookingsPerDolar = float64(s.Bookings) / c.Cost
		}
		if m.WindowHours > 0 {
			secs := m.WindowHours * 3600
			c.WindowIdle = m.PerHour * m.WindowHours
			c.WindowAtLoad = c.WindowIdle + requestCost(perSec(c.Writes)*secs, perSec(c.Lists)*secs)
		}
		out = append(out, c)
	}
	return out
}

// PrintCosts writes the cost table.
func PrintCosts(w io.Writer, m CostModel, costs []StageCost) {
	fmt.Fprintf(w, "cost model: $%.4f/h + $%.4f per M writes + $%.4f per M reads (x%.1f per list)\n",
		m.PerHour, m.PerMWrites, m.PerMReads, max(m.ReadsPerList, 1))
	fmt.Fprintf(w, "%-5s %-14s %12s %16s %16s", "stage", "load", "stage $", "$/M bookings", "bookings/$")
	if m.WindowHours > 0 {
		fmt.Fprintf(w, " %18s %14s", fmt.Sprintf("%gh window $", m.WindowHours), "idle window $")
	}
	fmt.Fprintln(w)
	for _, c := range costs {
		fmt.Fprintf(w, "%-5d %-14s %12.4f %16.2f %16.0f", c.Stage, c.Label, c.Cost, c.PerMBookings, c.BookingsPerDolar)
		if m.WindowHours > 0 {
			fmt.Fprintf(w, " %18.2f %14.2f", c.WindowAtLoad, c.WindowIdle)
		}
		fmt.Fprintln(w)
	}
}
