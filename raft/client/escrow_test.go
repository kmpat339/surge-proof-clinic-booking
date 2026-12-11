package client

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/internal/localcluster"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// An escrowed pool split over 3 groups sells every dose exactly once: groups
// that run dry get refilled by the rebalancer, nothing is oversold, and when
// it is over no dose is left in transit. Midway the node leading group 0 (the
// one running the rebalancer) is killed, and later brought back.
func TestEscrowPoolSellsOutAcrossGroups(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{Groups: 3})
	lc.Leaders(3 * time.Second)
	c, err := New(Config{Nodes: lc.Addrs()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	const doses = 300
	if err := c.Seed(ctx, wire.SeedRequest{Pools: []wire.Pool{{ClinicID: "c1", PoolID: "escrow-flu", Type: "flu", Total: doses}}}); err != nil {
		t.Fatal(err)
	}
	// Skew demand: most patients land on one group, so its share runs out
	// long before the others and only the rebalancer can keep it selling.
	booked, refused := 0, 0
	killed, restarted := "", false
	deadline := time.Now().Add(30 * time.Second)
	for i := 0; booked < doses; i++ {
		if booked == 100 && killed == "" {
			killed = lc.Leaders(3 * time.Second)[0]
			lc.Kill(killed)
		}
		if booked == 200 && !restarted {
			lc.Restart(killed)
			restarted = true
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d doses sold (%d refused, %d moved)", booked, doses, refused, lc.EscrowMoved())
		}
		p := fmt.Sprintf("p%d", i)
		if wire.RouteGroup("c1", "escrow-flu", p, 3) != 0 && i%5 != 0 {
			continue
		}
		h, err := c.Hold(ctx, "c1", "escrow-flu", p, "k")
		if err != nil {
			refused++
			time.Sleep(time.Millisecond)
			continue
		}
		if err := c.Confirm(ctx, h); err != nil {
			t.Fatal(err)
		}
		booked++
	}
	if _, err := c.Hold(ctx, "c1", "escrow-flu", "late", "k"); err == nil {
		t.Fatal("a dose was sold beyond the pool")
	}
	time.Sleep(200 * time.Millisecond) // let a last rebalance settle
	d := lc.Converge(5 * time.Second)
	if len(d.Pools) != 1 {
		t.Fatalf("merged pools: %+v", d.Pools)
	}
	p := d.Pools[0]
	if p.Total != doses || p.BookedDoses != doses || p.Remaining != 0 || d.EscrowInTransit != 0 {
		t.Fatalf("merged pool %+v, in transit %d", p, d.EscrowInTransit)
	}
	if lc.EscrowMoved() == 0 {
		t.Fatal("rebalancer never moved a dose")
	}
	for _, inv := range []string{"n1", "n2", "n3"} {
		for g := 0; g < 3; g++ {
			if err := lc.Group(inv, g).FSM().CheckInvariants(); err != nil {
				t.Fatalf("%s group %d: %v", inv, g, err)
			}
		}
	}
	t.Logf("sold %d, refused %d while waiting for a refill, moved %d", booked, refused, lc.EscrowMoved())
}
