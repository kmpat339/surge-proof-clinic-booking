package main

import (
	"context"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/loadgen"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/pgstore"
)

// postgresTarget drives the PostgreSQL store directly (Aurora or RDS
// PostgreSQL on AWS): the managed-SQL baseline of E6.
type postgresTarget struct {
	*pgstore.Store
}

func newPostgresTarget(url string, maxConns int) (loadgen.Target, error) {
	s, err := pgstore.Open(url, maxConns)
	if err != nil {
		return nil, err
	}
	return &postgresTarget{Store: s}, nil
}

func (t *postgresTarget) Name() string { return "postgres" }

// Seed creates the table if needed and inserts the dataset's slots.
func (t *postgresTarget) Seed(ctx context.Context, d loadgen.Dataset) error {
	if err := t.EnsureSchema(ctx); err != nil {
		return err
	}
	return t.Store.Seed(ctx, d.Slots())
}
