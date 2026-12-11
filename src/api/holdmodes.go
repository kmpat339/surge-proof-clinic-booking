package main

// This file exists only for experiment E2: HOLD_MODE swaps how Hold works so the
// three approaches can be compared with everything else identical.

import (
	"context"
	"fmt"
	"os"
	"sync"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/dynamostore"
)

// holdFunc has the same shape as slotstore.Store's Hold method.
type holdFunc func(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error)

// holdOverride is a store with a different Hold. Embedding slotstore.Store means
// Confirm, Release and ListOpen come from the real store unchanged; only the
// Hold method below replaces the embedded one.
type holdOverride struct {
	slotstore.Store
	hold holdFunc
}

// Hold calls the swapped-in hold function instead of the store's own Hold.
func (o holdOverride) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	return o.hold(ctx, clinicID, slotID, patientID, idempotencyKey)
}

// lockedHold wraps NaiveHold in a lock per slot. The locks live inside THIS
// server only: two requests for the same slot on this server take turns, but
// requests on other servers never see these locks.
// Input: the DynamoDB store. Output: a hold function with its own private locks.
func lockedHold(dyn *dynamostore.Store) holdFunc {
	var mu sync.Mutex                     // guards the locks map itself
	locks := make(map[string]*sync.Mutex) // "clinic/slot" -> that slot's lock
	return func(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
		// find this slot's lock, creating it on first use
		k := clinicID + "/" + slotID
		mu.Lock()
		l, ok := locks[k]
		if !ok {
			l = &sync.Mutex{}
			locks[k] = l
		}
		mu.Unlock() // only held for the map lookup, a few nanoseconds

		l.Lock()
		defer l.Unlock() // released after NaiveHold's read AND write are both done
		return dyn.NaiveHold(ctx, clinicID, slotID, patientID, idempotencyKey)
	}
}

// withHoldMode applies the HOLD_MODE env var to the DynamoDB store:
//   - "conditional" (default when unset): the real design, one conditional write
//   - "naive": read, then write with no condition
//   - "lock": naive inside a per-slot lock that exists in one server only
//
// Output: the store to serve with, the mode name (for the startup log), or an
// error for an unknown mode.
func withHoldMode(dyn *dynamostore.Store) (slotstore.Store, string, error) {
	switch mode := os.Getenv("HOLD_MODE"); mode {
	case "", "conditional":
		return dyn, "conditional", nil
	case "naive":
		return holdOverride{Store: dyn, hold: dyn.NaiveHold}, mode, nil
	case "lock":
		return holdOverride{Store: dyn, hold: lockedHold(dyn)}, mode, nil
	default:
		return nil, "", fmt.Errorf("unknown HOLD_MODE %q (want conditional, naive or lock)", mode)
	}
}
