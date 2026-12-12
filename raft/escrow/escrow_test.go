package escrow

import (
	"context"
	"testing"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

type fake struct {
	view []wire.EscrowGroup
	log  []wire.EscrowRequest
}

func (f *fake) Escrow(_ context.Context, r wire.EscrowRequest) error {
	f.log = append(f.log, r)
	return nil
}

// A transfer debited before a crash is finished (credit then settle) by the
// next pass, before any new move is planned.
func TestStepFinishesPendingTransfer(t *testing.T) {
	f := &fake{view: []wire.EscrowGroup{
		{Shares: []wire.EscrowShare{{Clinic: "c", Pool: "escrow-p", Remaining: 10}},
			Outgoing: []wire.EscrowTransfer{{ID: "t1", Clinic: "c", Pool: "escrow-p", Doses: 4, Target: 1}}},
		{Shares: []wire.EscrowShare{{Clinic: "c", Pool: "escrow-p", Remaining: 10}}},
	}}
	r := &Rebalancer{Client: f, View: func() []wire.EscrowGroup { return f.view }}
	if err := r.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.log) != 2 || f.log[0].Op != "credit" || f.log[0].Group != 1 || f.log[0].Doses != 4 ||
		f.log[1].Op != "settle" || f.log[1].Group != 0 || f.log[1].Transfer != "t1" {
		t.Fatalf("steps: %+v", f.log)
	}
}

func TestStepRefillsEmptyShareFromFullest(t *testing.T) {
	f := &fake{view: []wire.EscrowGroup{
		{Shares: []wire.EscrowShare{{Clinic: "c", Pool: "escrow-p", Remaining: 2}}},
		{Shares: []wire.EscrowShare{{Clinic: "c", Pool: "escrow-p", Remaining: 0}}},
		{Shares: []wire.EscrowShare{{Clinic: "c", Pool: "escrow-p", Remaining: 9}}},
	}}
	r := &Rebalancer{Client: f, View: func() []wire.EscrowGroup { return f.view }}
	if err := r.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.log) != 3 || f.log[0].Op != "debit" || f.log[0].Group != 2 || f.log[0].Target != 1 || f.log[0].Doses != 4 ||
		f.log[1].Op != "credit" || f.log[1].Group != 1 || f.log[2].Op != "settle" || f.log[2].Group != 2 {
		t.Fatalf("steps: %+v", f.log)
	}
	if r.Moved() != 4 {
		t.Fatalf("moved %d", r.Moved())
	}
}
