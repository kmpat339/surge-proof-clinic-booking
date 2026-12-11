//go:build nodynamo

package main

import (
	"context"
	"errors"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/loadgen"
)

// Built with -tags nodynamo (no AWS SDK available): the DynamoDB target is off.
func newDynamoTarget(context.Context, string, string, bool) (loadgen.Target, error) {
	return nil, errors.New("this loadgen was built with -tags nodynamo; rebuild without it for -target dynamodb")
}
