package client

// Experiments that run in-process (no AWS needed, also on Windows). They are
// skipped unless EXP_OUT names a directory for their CSV files:
//
//	EXP_OUT=results go test ./raft/client -run TestExp -v -timeout 30m
//
// raft/scripts/exp/run-local.ps1 / run-local.sh run them for you.

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/internal/localcluster"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

func expOut(t *testing.T, name string) *csv.Writer {
	t.Helper()
	dir := os.Getenv("EXP_OUT")
	if dir == "" {
		t.Skip("experiment: set EXP_OUT=<dir> to run it")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	w := csv.NewWriter(f)
	t.Cleanup(w.Flush)
	return w
}

func envList(name, def string) []string {
	v := os.Getenv(name)
	if v == "" {
		v = def
	}
	return strings.Split(v, ",")
}

// TestExpEscrowStaleness: how often does an escrowed dose pool answer "sold
// out" to a patient while another group still has doses, and how long does
// the pool take to sell out, as demand skew and the rebalancer's period vary?
func TestExpEscrowStaleness(t *testing.T) {
	w := expOut(t, "escrow.csv")
	w.Write([]string{"skew", "interval", "doses", "rate", "attempts", "booked", "refused", "false_soldout",
		"false_soldout_share_of_attempts", "sellout_s", "moved", "stranded"})
	doses, _ := strconv.Atoi(envList("EXP_ESCROW_DOSES", "1500")[0])
	rate, _ := strconv.Atoi(envList("EXP_ESCROW_RATE", "400")[0])
	skews := map[string][3]float64{"uniform": {1. / 3, 1. / 3, 1. / 3}, "80-10-10": {0.8, 0.1, 0.1}}
	for _, skewName := range []string{"uniform", "80-10-10"} {
		for _, iv := range envList("EXP_ESCROW_INTERVALS", "20ms,100ms,1s,5s") {
			every, err := time.ParseDuration(iv)
			if err != nil {
				t.Fatal(err)
			}
			t.Run(skewName+"/"+iv, func(t *testing.T) {
				row := escrowRun(t, skews[skewName], every, doses, rate)
				w.Write(append([]string{skewName, iv}, row...))
				w.Flush()
			})
		}
	}
}

func escrowRun(t *testing.T, skew [3]float64, every time.Duration, doses, rate int) []string {
	lc := localcluster.Start(t, localcluster.Options{Groups: 3, EscrowInterval: every})
	lc.Leaders(5 * time.Second)
	c, err := New(Config{Nodes: lc.Addrs()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	const clinic, pool = "c1", "escrow-exp"
	if err := c.Seed(ctx, wire.SeedRequest{Pools: []wire.Pool{{ClinicID: clinic, PoolID: pool, Type: "flu", Total: uint32(doses)}}}); err != nil {
		t.Fatal(err)
	}
	// Remaining doses per group, read from each group's leader.
	remaining := func() (per [3]uint32) {
		for g := 0; g < 3; g++ {
			for _, id := range lc.IDs {
				r := lc.Group(id, g)
				if r == nil || r.Node().Status().Role != core.Leader {
					continue
				}
				shares, _ := r.FSM().EscrowState()
				for _, s := range shares {
					if s.Pool == pool {
						per[g] = s.Remaining
					}
				}
			}
		}
		return
	}
	var next [3]atomic.Int64
	patient := func(g int) string { // the next patient whose holds route to group g
		for {
			p := fmt.Sprintf("g%d-p%d", g, next[g].Add(1))
			if wire.RouteGroup(clinic, pool, p, 3) == g {
				return p
			}
		}
	}
	var attempts, booked, refused, falseOut atomic.Int64
	rng := rand.New(rand.NewSource(1))
	var rmu sync.Mutex
	pick := func() int {
		rmu.Lock()
		defer rmu.Unlock()
		x := rng.Float64()
		if x < skew[0] {
			return 0
		}
		if x < skew[0]+skew[1] {
			return 1
		}
		return 2
	}
	start := time.Now()
	deadline := start.Add(120 * time.Second)
	tk := time.NewTicker(time.Second / time.Duration(rate))
	defer tk.Stop()
	var wg sync.WaitGroup
	for int(booked.Load()) < doses && time.Now().Before(deadline) {
		<-tk.C
		wg.Add(1)
		go func() {
			defer wg.Done()
			g := pick()
			p := patient(g)
			attempts.Add(1)
			h, err := c.Hold(ctx, clinic, pool, p, "k")
			if err == nil {
				if c.Confirm(ctx, h) == nil {
					booked.Add(1)
				}
				return
			}
			if errors.Is(err, slotstore.ErrSlotTaken) {
				refused.Add(1)
				left := remaining()
				if left[0]+left[1]+left[2] > left[g] {
					falseOut.Add(1) // sold out here, but another group still had doses
				}
			}
		}()
	}
	sellout := time.Since(start).Seconds()
	wg.Wait()
	left := remaining()
	stranded := int(left[0] + left[1] + left[2])
	if int(booked.Load()) < doses {
		sellout = -1
	}
	t.Logf("attempts %d booked %d refused %d false sold-out %d sellout %.2fs moved %d stranded %d",
		attempts.Load(), booked.Load(), refused.Load(), falseOut.Load(), sellout, lc.EscrowMoved(), stranded)
	share := 0.0
	if a := attempts.Load(); a > 0 {
		share = float64(falseOut.Load()) / float64(a)
	}
	if int(booked.Load()) > doses {
		t.Fatalf("oversold: %d of %d", booked.Load(), doses)
	}
	return []string{strconv.Itoa(doses), strconv.Itoa(rate), strconv.FormatInt(attempts.Load(), 10), strconv.FormatInt(booked.Load(), 10),
		strconv.FormatInt(refused.Load(), 10), strconv.FormatInt(falseOut.Load(), 10), strconv.FormatFloat(share, 'f', 4, 64),
		strconv.FormatFloat(sellout, 'f', 2, 64), strconv.FormatUint(lc.EscrowMoved(), 10), strconv.Itoa(stranded)}
}

// TestExpClockSkew: one node's wall clock is off by an offset. While it
// leads, the replicated "now" (the time holds expire by) follows its clock;
// when a correct node takes over, the replicated time never goes backwards,
// it waits. Measures how far the replicated time strays from true time, that
// it never runs backwards, and that the booking invariants hold.
func TestExpClockSkew(t *testing.T) {
	w := expOut(t, "clock.csv")
	w.Write([]string{"offset", "t_s", "leader", "fsm_minus_true_ms"})
	sum := expOutFile(t, "clock-summary.csv")
	sum.Write([]string{"offset", "max_ahead_ms", "max_behind_ms", "backward_steps", "holds_expire_early_by_up_to_ms", "holds_expire_late_by_up_to_ms"})
	for _, off := range envList("EXP_CLOCK_OFFSETS", "100ms,1s,5s,-1s,-5s") {
		d, err := time.ParseDuration(off)
		if err != nil {
			t.Fatal(err)
		}
		t.Run(off, func(t *testing.T) {
			rows, ahead, behind, back := clockRun(t, d)
			for _, r := range rows {
				w.Write(append([]string{off}, r...))
			}
			w.Flush()
			sum.Write([]string{off, ff(ahead), ff(behind), strconv.Itoa(back), ff(ahead), ff(-behind)})
			sum.Flush()
		})
	}
}

func expOutFile(t *testing.T, name string) *csv.Writer { return expOut(t, name) }

func ff(v float64) string { return strconv.FormatFloat(v, 'f', 1, 64) }

func clockRun(t *testing.T, off time.Duration) (rows [][]string, aheadMs, behindMs float64, backward int) {
	lc := localcluster.Start(t, localcluster.Options{ClockFor: func(id string) func() time.Time {
		if id == "n2" {
			return func() time.Time { return time.Now().Add(off) }
		}
		return time.Now
	}})
	lead := lc.Leader(5 * time.Second)
	ctx := context.Background()
	transfer := func(to string) {
		t.Helper()
		for i := 0; i < 50; i++ {
			cur := lc.Leader(5 * time.Second)
			if cur == to {
				return
			}
			c, cancel := context.WithTimeout(ctx, 2*time.Second)
			lc.Replica(cur).Node().TransferLeadership(c, to)
			cancel()
		}
		t.Fatalf("could not move leadership to %s", to)
	}
	if lead != "n1" {
		transfer("n1")
	}
	c, err := New(Config{Nodes: lc.Addrs()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// A steady trickle of writes moves the replicated clock forward.
	wctx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; wctx.Err() == nil; i++ {
			c.Seed(wctx, wire.SeedRequest{Slots: []wire.Slot{{ClinicID: "c1", SlotID: fmt.Sprintf("s%06d", i), Type: "covid"}}})
			time.Sleep(10 * time.Millisecond)
		}
	}()
	start := time.Now()
	var last time.Time
	sample := func(phase time.Duration) {
		end := time.Now().Add(phase)
		for time.Now().Before(end) {
			id := lc.Leader(5 * time.Second)
			now := lc.Replica(id).FSM().Now()
			if now.IsZero() { // nothing applied yet
				time.Sleep(10 * time.Millisecond)
				continue
			}
			if now.Before(last) {
				backward++
			}
			last = now
			diff := float64(now.Sub(time.Now())) / 1e6
			aheadMs, behindMs = max(aheadMs, diff), min(behindMs, diff)
			rows = append(rows, []string{strconv.FormatFloat(time.Since(start).Seconds(), 'f', 2, 64), id, strconv.FormatFloat(diff, 'f', 1, 64)})
			time.Sleep(50 * time.Millisecond)
		}
	}
	abs := off
	if abs < 0 {
		abs = -abs
	}
	sample(2 * time.Second)     // correct leader
	transfer("n2")              // skewed leader
	sample(2*time.Second + abs) // long enough for a slow clock to catch up
	transfer("n1")              // correct leader again
	sample(2*time.Second + abs) // a fast clock's lead drains away
	stop()
	wg.Wait()
	for _, id := range lc.IDs {
		if r := lc.Replica(id); r != nil {
			if err := r.FSM().CheckInvariants(); err != nil {
				t.Fatalf("%s: %v", id, err)
			}
		}
	}
	t.Logf("offset %v: replicated time ahead by up to %.0f ms, behind by up to %.0f ms, %d backward steps", off, aheadMs, behindMs, backward)
	if backward > 0 {
		t.Errorf("replicated time ran backwards %d times", backward)
	}
	return
}
