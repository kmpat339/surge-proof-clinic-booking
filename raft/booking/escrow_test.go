package booking

import (
	"testing"
	"time"
)

func escrowCmd(t CmdType, pool string, doses uint32, id, target string) Command {
	return Command{Type: t, Clinic: "c1", ID: pool, Total: doses, IdemKey: id, Patient: target}
}

func TestEscrowDebitCreditSettleAreIdempotent(t *testing.T) {
	src, dst := newHarness(t), newHarness(t)
	src.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "escrow-p", ApptTyp: "covid", Total: 10})
	dst.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "escrow-p", ApptTyp: "covid", Total: 0})

	if r := src.one(t0, escrowCmd(CmdEscrowDebit, "escrow-p", 11, "x1", "1")); r.Code != CodeSlotTaken {
		t.Fatalf("debit of more than the share: %+v", r)
	}
	for i := 0; i < 2; i++ { // second time is a retry
		if r := src.one(t0, escrowCmd(CmdEscrowDebit, "escrow-p", 4, "x1", "1")); r.Code != OK {
			t.Fatalf("debit %d: %+v", i, r)
		}
		if r := dst.one(t0, escrowCmd(CmdEscrowCredit, "escrow-p", 4, "x1", "")); r.Code != OK {
			t.Fatalf("credit %d: %+v", i, r)
		}
	}
	d := src.f.Export()
	if p := d.Pools[0]; p.Total != 6 || p.Remaining != 6 || d.EscrowInTransit != 4 {
		t.Fatalf("source after debit: %+v in transit %d", p, d.EscrowInTransit)
	}
	if p := dst.f.Export().Pools[0]; p.Total != 4 || p.Remaining != 4 {
		t.Fatalf("target after credit: %+v", p)
	}
	_, out := src.f.EscrowState()
	if len(out) != 1 || out[0].Target != 1 || out[0].Doses != 4 {
		t.Fatalf("outgoing transfers: %+v", out)
	}
	for i := 0; i < 2; i++ {
		if r := src.one(t0, escrowCmd(CmdEscrowSettle, "escrow-p", 0, "x1", "")); r.Code != OK {
			t.Fatalf("settle %d: %+v", i, r)
		}
	}
	if d := src.f.Export(); d.EscrowInTransit != 0 || d.Pools[0].Total != 6 {
		t.Fatalf("source after settle: %+v", d)
	}
	// A settled debit retried much later must not take doses again.
	if r := src.one(t0, escrowCmd(CmdEscrowDebit, "escrow-p", 4, "x2", "1")); r.Code != OK {
		t.Fatal(r)
	}
	if p := src.f.Export().Pools[0]; p.Total != 2 {
		t.Fatalf("second transfer: %+v", p)
	}
}

func TestEscrowDebitCannotTakeHeldDoses(t *testing.T) {
	h := newHarness(t)
	h.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "escrow-p", ApptTyp: "covid", Total: 3})
	a := h.one(t0, hold("c1", "escrow-p", "a", "1"))
	h.one(t0, hold("c1", "escrow-p", "b", "1"))
	if r := h.one(t0, escrowCmd(CmdEscrowDebit, "escrow-p", 2, "x1", "1")); r.Code != CodeSlotTaken {
		t.Fatalf("debit took held doses: %+v", r)
	}
	if r := h.one(t0, escrowCmd(CmdEscrowDebit, "escrow-p", 1, "x2", "1")); r.Code != OK {
		t.Fatalf("debit of the free dose: %+v", r)
	}
	h.one(t0.Add(time.Minute), confirm(a.Hold))
	// b's hold expires; its dose is free again and can move.
	if r := h.one(t0.Add(10*time.Minute), escrowCmd(CmdEscrowDebit, "escrow-p", 1, "x3", "1")); r.Code != OK {
		t.Fatalf("debit after expiry: %+v", r)
	}
	if p := h.f.Export().Pools[0]; p.Total != 1 || p.BookedDoses != 1 || p.Remaining != 0 {
		t.Fatalf("pool: %+v", p)
	}
}

func TestEscrowSnapshotKeepsTransfers(t *testing.T) {
	h := newHarness(t)
	h.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "escrow-p", ApptTyp: "covid", Total: 10})
	h.one(t0, escrowCmd(CmdEscrowDebit, "escrow-p", 3, "out-1", "2"))
	h.one(t0, escrowCmd(CmdEscrowCredit, "escrow-p", 5, "in-1", ""))
	idx, data := h.f.Snapshot()
	g := NewFSM()
	if err := g.Restore(idx, data); err != nil {
		t.Fatal(err)
	}
	_, out := g.EscrowState()
	if len(out) != 1 || out[0].ID != "out-1" || out[0].Target != 2 || out[0].Doses != 3 {
		t.Fatalf("restored transfers: %+v", out)
	}
	h2 := &harness{t: t, f: g, idx: idx}
	// Both records survived: retries are still no-ops after a restore.
	h2.one(t0, escrowCmd(CmdEscrowDebit, "escrow-p", 3, "out-1", "2"))
	h2.one(t0, escrowCmd(CmdEscrowCredit, "escrow-p", 5, "in-1", ""))
	if p := g.Export().Pools[0]; p.Total != 12 || p.Remaining != 12 {
		t.Fatalf("restored pool after retries: %+v", p)
	}
}
