// Package pgstore is the slot store on PostgreSQL: the managed-SQL baseline
// for experiment E6 (Aurora PostgreSQL or RDS PostgreSQL on AWS, a local
// Postgres in tests). It follows the DynamoDB store's rules exactly (one
// atomic statement per operation, the same retry and expiry rules, no
// one-hold-per-patient, no dose pools), so E6 compares the databases, not
// different semantics.
//
// Every write is ONE conditional UPDATE, the best a row store can do for a
// hold: Postgres locks the row for the update, so two patients racing for one
// slot are serialized and exactly one matches the WHERE clause. That row lock
// is also the cost E6 measures: on a hot slot every attempt queues behind the
// one before it (a cross-AZ commit each on Aurora).
//
// Time comes from the database (now()), so every booking server agrees on
// when a hold expires. Postgres keeps microseconds, so a receipt's ExpiresAt
// round-trips exactly.
package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/lib/pq" // the "postgres" database/sql driver

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

var _ slotstore.Store = (*Store)(nil)

// Schema creates the slots table. Exec it once (EnsureSchema does).
const Schema = `
CREATE TABLE IF NOT EXISTS slots (
	clinic_id  text        NOT NULL,
	slot_id    text        NOT NULL,
	type       text        NOT NULL,
	start_at   timestamptz NOT NULL,
	status     text        NOT NULL DEFAULT 'open', -- open | held | booked
	held_by    text,
	hold_until timestamptz,
	hold_key   text,                                -- idempotency key of the current hold
	PRIMARY KEY (clinic_id, slot_id)
);
CREATE INDEX IF NOT EXISTS slots_by_type ON slots (clinic_id, type, start_at, slot_id);
`

// Store is a slot store on one Postgres database.
type Store struct {
	db *sql.DB
}

// Open connects to Postgres (a URL like
// "postgres://user:pass@host:5432/db?sslmode=require") and sizes the
// connection pool. maxConns <= 0 means 64.
func Open(url string, maxConns int) (*Store, error) {
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, err
	}
	if maxConns <= 0 {
		maxConns = 64
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	db.SetConnMaxIdleTime(5 * time.Minute)
	return &Store{db: db}, nil
}

// New wraps an existing *sql.DB.
func New(db *sql.DB) *Store { return &Store{db: db} }

// DB returns the underlying pool.
func (s *Store) DB() *sql.DB { return s.db }

// Close closes the pool.
func (s *Store) Close() error { return s.db.Close() }

// EnsureSchema creates the table and index if they are missing.
func (s *Store) EnsureSchema(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, Schema)
	return err
}

// holdInterval is slotstore.HoldDuration as a Postgres interval.
var holdInterval = fmt.Sprintf("%d milliseconds", slotstore.HoldDuration.Milliseconds())

// Hold reserves a slot with one conditional UPDATE: only if the slot is open,
// or its hold has expired. A retry under the same patient and idempotency key
// (the slot still held, or booked, by them under that key) gets the original
// receipt back and writes nothing, so retrying can't extend a hold.
func (s *Store) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	var until time.Time
	err := s.db.QueryRowContext(ctx, `
		UPDATE slots
		   SET status = 'held', held_by = $3, hold_until = now() + $5::interval, hold_key = $4
		 WHERE clinic_id = $1 AND slot_id = $2
		   AND (status = 'open' OR (status = 'held' AND hold_until < now()))
		RETURNING hold_until`,
		clinicID, slotID, patientID, idempotencyKey, holdInterval).Scan(&until)
	if err == nil {
		return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: until.UTC()}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return slotstore.Hold{}, err
	}
	// The condition failed: no such slot, someone else has it, or this is a
	// retry of our own hold.
	var status string
	var heldBy, holdKey sql.NullString
	var holdUntil sql.NullTime
	var live bool
	err = s.db.QueryRowContext(ctx, `
		SELECT status, held_by, hold_key, hold_until, coalesce(hold_until > now(), false)
		  FROM slots WHERE clinic_id = $1 AND slot_id = $2`,
		clinicID, slotID).Scan(&status, &heldBy, &holdKey, &holdUntil, &live)
	if errors.Is(err, sql.ErrNoRows) {
		return slotstore.Hold{}, slotstore.ErrNotFound
	}
	if err != nil {
		return slotstore.Hold{}, err
	}
	mine := idempotencyKey != "" && heldBy.String == patientID && holdKey.String == idempotencyKey
	if mine && (status == string(slotstore.StatusBooked) || (status == string(slotstore.StatusHeld) && live)) {
		return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: holdUntil.Time.UTC(), Replayed: true}, nil
	}
	return slotstore.Hold{}, slotstore.ErrSlotTaken
}

// Confirm turns a live hold into a booking: only if the slot is held by this
// patient and not expired, or already booked by them (a retry after a lost
// reply, which reports success again). hold_until stays, so a retried Hold
// can still return the original receipt.
func (s *Store) Confirm(ctx context.Context, h slotstore.Hold) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE slots SET status = 'booked'
		 WHERE clinic_id = $1 AND slot_id = $2 AND held_by = $3
		   AND ((status = 'held' AND hold_until > now()) OR status = 'booked')`,
		h.ClinicID, h.SlotID, h.PatientID)
	return holdErr(res, err)
}

// Release gives a held slot back early: only if it is still held by this
// patient and not expired.
func (s *Store) Release(ctx context.Context, h slotstore.Hold) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE slots SET status = 'open', held_by = NULL, hold_until = NULL, hold_key = NULL
		 WHERE clinic_id = $1 AND slot_id = $2 AND held_by = $3
		   AND status = 'held' AND hold_until > now()`,
		h.ClinicID, h.SlotID, h.PatientID)
	return holdErr(res, err)
}

func holdErr(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return slotstore.ErrHoldExpired
	}
	return nil
}

// ListOpen returns the open slots of one type at a clinic (including slots
// whose hold has expired), sorted by start time, then slot ID.
func (s *Store) ListOpen(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT slot_id, start_at FROM slots
		 WHERE clinic_id = $1 AND type = $2
		   AND (status = 'open' OR (status = 'held' AND hold_until < now()))
		 ORDER BY start_at, slot_id`, clinicID, apptType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []slotstore.Slot{}
	for rows.Next() {
		sl := slotstore.Slot{ClinicID: clinicID, Type: apptType, Status: slotstore.StatusOpen}
		if err := rows.Scan(&sl.SlotID, &sl.Start); err != nil {
			return nil, err
		}
		sl.Start = sl.Start.UTC()
		out = append(out, sl)
	}
	return out, rows.Err()
}

// Seed inserts open slots, 1000 per statement. Slots that already exist are
// left as they are.
func (s *Store) Seed(ctx context.Context, slots []slotstore.Slot) error {
	const chunk = 1000
	for i := 0; i < len(slots); i += chunk {
		part := slots[i:min(i+chunk, len(slots))]
		var b strings.Builder
		b.WriteString("INSERT INTO slots (clinic_id, slot_id, type, start_at) VALUES ")
		args := make([]any, 0, 4*len(part))
		for j, sl := range part {
			if j > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, "($%d,$%d,$%d,$%d)", 4*j+1, 4*j+2, 4*j+3, 4*j+4)
			args = append(args, sl.ClinicID, sl.SlotID, sl.Type, sl.Start.UTC())
		}
		b.WriteString(" ON CONFLICT (clinic_id, slot_id) DO NOTHING")
		if _, err := s.db.ExecContext(ctx, b.String(), args...); err != nil {
			return err
		}
	}
	return nil
}
