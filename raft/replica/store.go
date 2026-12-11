package replica

import (
	"context"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// The Replica is a slotstore.Store when called on the leader. Other nodes
// return a core.NotLeaderError naming the leader; the network client (stage 9)
// follows that hint.
var _ slotstore.Store = (*Replica)(nil)

// Hold reserves a slot (or one dose, if slotID names a dose pool).
func (r *Replica) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	res, err := r.Submit(ctx, booking.Command{Type: booking.CmdHold, Clinic: clinicID, ID: slotID,
		Patient: patientID, IdemKey: idempotencyKey})
	if err != nil {
		return slotstore.Hold{}, err
	}
	return res.Hold, res.Code.Err()
}

// Confirm turns a live hold into a booking. Retrying a successful confirm is safe.
func (r *Replica) Confirm(ctx context.Context, h slotstore.Hold) error {
	return r.submitReceipt(ctx, booking.CmdConfirm, h)
}

// Release gives a held slot or dose back early.
func (r *Replica) Release(ctx context.Context, h slotstore.Hold) error {
	return r.submitReceipt(ctx, booking.CmdRelease, h)
}

func (r *Replica) submitReceipt(ctx context.Context, t booking.CmdType, h slotstore.Hold) error {
	res, err := r.Submit(ctx, booking.Command{Type: t, Clinic: h.ClinicID, ID: h.SlotID,
		Patient: h.PatientID, Expires: h.ExpiresAt})
	if err != nil {
		return err
	}
	return res.Code.Err()
}

// ListOpen returns the open slots of one type at a clinic, linearizably: the
// answer reflects every hold, confirm and release that completed before it was
// called. See reads.go for how.
func (r *Replica) ListOpen(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	open, err := r.ListOpenView(ctx, clinicID, apptType)
	if err != nil {
		return nil, err
	}
	// The state machine's list is shared with its cache; hand out a copy.
	return append([]slotstore.Slot{}, open...), nil
}

// ListOpenView is ListOpen without the copy: the result is shared with the
// state machine's cache and must not be modified. The server uses it, since
// it copies every slot into its wire format anyway.
func (r *Replica) ListOpenView(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	return leasedRead(r, ctx, func() []slotstore.Slot {
		return r.fsm.ListOpen(clinicID, apptType, r.readTime())
	})
}

// ---------------------------------------------------------------- setup helpers

// SeedSlots creates one-of-a-kind slots. Seeding an ID that exists is an error.
func (r *Replica) SeedSlots(ctx context.Context, slots []slotstore.Slot) error {
	cmds := make([]booking.Command, len(slots))
	for i, s := range slots {
		cmds[i] = booking.Command{Type: booking.CmdSeedSlot, Clinic: s.ClinicID, ID: s.SlotID,
			ApptTyp: s.Type, Start: s.Start}
	}
	return r.submitAll(ctx, cmds)
}

// SeedPool creates a dose pool of total doses.
func (r *Replica) SeedPool(ctx context.Context, clinicID, poolID, apptType string, start time.Time, total uint32) error {
	return r.submitAll(ctx, []booking.Command{{Type: booking.CmdSeedPool, Clinic: clinicID, ID: poolID,
		ApptTyp: apptType, Start: start, Total: total}})
}

// SetPolicy changes store-wide rules (booking.PolicyX bits) through the log,
// so every node switches at the same point.
func (r *Replica) SetPolicy(ctx context.Context, bits uint32) error {
	return r.submitAll(ctx, []booking.Command{{Type: booking.CmdSetPolicy, Total: bits}})
}

// submitAll submits commands concurrently (they batch into few log entries)
// and returns the first error.
func (r *Replica) submitAll(ctx context.Context, cmds []booking.Command) error {
	errs := make(chan error, len(cmds))
	for _, c := range cmds {
		go func(c booking.Command) {
			res, err := r.Submit(ctx, c)
			if err == nil {
				err = res.Code.Err()
			}
			errs <- err
		}(c)
	}
	var first error
	for range cmds {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Escrow applies one escrow command (CmdEscrowDebit, Credit or Settle, or a
// SeedPool for a share) through this group's log.
func (r *Replica) Escrow(ctx context.Context, cmd booking.Command) error {
	res, err := r.Submit(ctx, cmd)
	if err != nil {
		return err
	}
	return res.Code.Err()
}
