package octopus_test

import (
	"context"
	"testing"
	"time"

	"github.com/alex-cos/octopus"
	"github.com/stretchr/testify/assert"
)

type ctxKey struct{}

// startCapturing starts a worker that hands over its Lifecycle, then waits for
// Done before returning.
func startCapturing(ctx context.Context, t *testing.T, mgr *octopus.Octopus) octopus.Lifecycle {
	t.Helper()
	lifecycles := make(chan octopus.Lifecycle, 1)
	must(t, assert.NoError(t, mgr.Start(ctx, "w", func(lc octopus.Lifecycle) error {
		lifecycles <- lc
		<-lc.Done()
		return nil
	})))
	return receive(t, lifecycles)
}

func TestContextInheritsFromParent(t *testing.T) {
	t.Parallel()

	deadline := time.Now().Add(time.Hour)
	parent, cancel := context.WithDeadline(
		context.WithValue(t.Context(), ctxKey{}, "value"), deadline)
	t.Cleanup(cancel)

	mgr := testManager(t)
	lc := startCapturing(parent, t, mgr)
	ctx := lc.Context()

	assert.Equal(t, "value", ctx.Value(ctxKey{}))
	got, ok := ctx.Deadline()
	assert.True(t, ok)
	assert.Equal(t, deadline, got)
	assert.NoError(t, ctx.Err())
	assert.Equal(t, lc.Done(), ctx.Done())

	must(t, assert.NoError(t, mgr.Stop("w")))
}

func TestContextCancellation(t *testing.T) {
	t.Parallel()

	cancellations := map[string]func(*testing.T, *octopus.Octopus, context.CancelFunc){
		"stop": func(t *testing.T, mgr *octopus.Octopus, _ context.CancelFunc) {
			t.Helper()
			assert.NoError(t, mgr.Stop("w"))
		},
		"shutdown": func(t *testing.T, mgr *octopus.Octopus, _ context.CancelFunc) {
			t.Helper()
			assert.NoError(t, mgr.ShutdownAll())
		},
		"parent": func(_ *testing.T, _ *octopus.Octopus, cancel context.CancelFunc) {
			cancel()
		},
	}

	for name, trigger := range cancellations {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			parent, cancel := context.WithCancel(t.Context())
			defer cancel()

			mgr := testManager(t)
			ctx := startCapturing(parent, t, mgr).Context()

			trigger(t, mgr, cancel)

			receive(t, ctx.Done())
			assert.ErrorIs(t, ctx.Err(), context.Canceled)
		})
	}
}

// A call blocked on the worker context must be interrupted by Stop.
func TestContextInterruptsBlockingCall(t *testing.T) {
	t.Parallel()

	mgr := testManager(t)
	entered := make(chan struct{})
	result := make(chan error, 1)

	blockingCall := func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	must(t, assert.NoError(t, mgr.Start(t.Context(), "w", func(lc octopus.Lifecycle) error {
		err := blockingCall(lc.Context())
		result <- err
		return err
	})))

	receive(t, entered)
	must(t, assert.NoError(t, mgr.Stop("w")))
	assert.ErrorIs(t, receive(t, result), context.Canceled)
}
