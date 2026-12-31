package octopus_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alex-cos/octopus"
	"github.com/stretchr/testify/assert"
)

// must stops the test when an assertion has failed.
func must(t *testing.T, ok bool) {
	t.Helper()
	if !ok {
		t.FailNow()
	}
}

// receive waits for a value on ch and fails the test if none arrives in time.
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("timed out")
		panic("unreachable")
	}
}

// --- Stop returns only once the cleanup is complete --------------------------

func TestStopReturnsAfterOnStop(t *testing.T) {
	t.Parallel()

	var hookDone atomic.Bool
	mgr := octopus.NewOctopus(octopus.WithOnStop(func(string, error) {
		time.Sleep(50 * time.Millisecond)
		hookDone.Store(true)
	}))

	must(t, assert.NoError(t, mgr.Start(t.Context(), "w", simpleWorker)))
	must(t, assert.NoError(t, mgr.Stop("w")))

	assert.True(t, hookDone.Load(), "onStop should have completed when Stop returns")
}

func TestImmediateRestartAfterStop(t *testing.T) {
	t.Parallel()

	mgr := octopus.NewOctopus(octopus.WithLogger(slog.New(slog.DiscardHandler)))

	for i := range 10000 {
		must(t, assert.NoError(t, mgr.Start(t.Context(), "w", simpleWorker), "iteration %d", i))
		must(t, assert.NoError(t, mgr.Stop("w"), "iteration %d", i))
		must(t, assert.False(t, mgr.IsRunning("w"), "iteration %d", i))
	}
}

// --- An orphaned worker leaves its replacement alone -------------------------

func TestOrphanKeepsReplacement(t *testing.T) {
	t.Parallel()

	exited := make(chan struct{}, 2)
	mgr := octopus.NewOctopus(octopus.WithOnStop(func(string, error) {
		exited <- struct{}{}
	}))

	release := make(chan struct{})
	stubborn := func(octopus.Lifecycle) error {
		<-release
		return nil
	}
	must(t, assert.NoError(t, mgr.Start(t.Context(), "w", stubborn,
		octopus.WithWorkerTimeout(50*time.Millisecond))))
	must(t, assert.ErrorIs(t, mgr.Stop("w"), octopus.ErrStopTimeout))

	must(t, assert.NoError(t, mgr.Start(t.Context(), "w", simpleWorker)))

	// Let the orphan finish and wait for its cleanup.
	close(release)
	receive(t, exited)

	assert.True(t, mgr.IsRunning("w"), "replacement should still be registered")
	must(t, assert.NoError(t, mgr.Stop("w")))
}

// --- The worker context is cancelled when the worker exits -------------------

func TestContextCancelledOnExit(t *testing.T) {
	t.Parallel()

	exits := map[string]func() error{
		"return": func() error { return nil },
		"error":  func() error { return errors.New("failed") },
		"panic":  func() error { panic("boom") },
	}

	for name, exit := range exits {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			stopped := make(chan struct{})
			mgr := octopus.NewOctopus(octopus.WithOnStop(func(string, error) {
				close(stopped)
			}))

			lifecycles := make(chan octopus.Lifecycle, 1)
			must(t, assert.NoError(t, mgr.Start(t.Context(), "w", func(lc octopus.Lifecycle) error {
				lifecycles <- lc
				return exit()
			})))

			lc := receive(t, lifecycles)
			receive(t, stopped)

			assert.ErrorIs(t, lc.Err(), context.Canceled)
		})
	}
}

// --- Hooks cannot deadlock or crash the manager ------------------------------

func TestOnStartCanCallManager(t *testing.T) {
	t.Parallel()

	var mgr *octopus.Octopus
	running := make(chan bool, 1)
	mgr = octopus.NewOctopus(octopus.WithOnStart(func(id string) {
		running <- mgr.IsRunning(id)
	}))

	started := make(chan error, 1)
	go func() { started <- mgr.Start(t.Context(), "w", simpleWorker) }()

	must(t, assert.NoError(t, receive(t, started)))
	assert.True(t, receive(t, running))
	must(t, assert.NoError(t, mgr.Stop("w")))
}

func TestOnStartPanic(t *testing.T) {
	t.Parallel()

	mgr := octopus.NewOctopus(octopus.WithOnStart(func(string) {
		panic("hook")
	}))

	launched := make(chan struct{})
	must(t, assert.NoError(t, mgr.Start(t.Context(), "w", func(lc octopus.Lifecycle) error {
		close(launched)
		<-lc.Done()
		return nil
	})))

	receive(t, launched)
	must(t, assert.NoError(t, mgr.Stop("w")))
	must(t, assert.NoError(t, mgr.ShutdownAll()))
}

func TestOnStopPanic(t *testing.T) {
	t.Parallel()

	mgr := octopus.NewOctopus(octopus.WithOnStop(func(string, error) {
		panic("hook")
	}))

	must(t, assert.NoError(t, mgr.Start(t.Context(), "w", simpleWorker)))
	must(t, assert.NoError(t, mgr.Stop("w")))
	must(t, assert.NoError(t, mgr.ShutdownAll()))
}

func TestOnStopCanCallManager(t *testing.T) {
	t.Parallel()

	var mgr *octopus.Octopus
	results := make(chan error, 3)
	var restarted atomic.Bool
	mgr = octopus.NewOctopus(octopus.WithOnStop(func(id string, _ error) {
		if !restarted.CompareAndSwap(false, true) {
			return
		}
		results <- mgr.Stop(id)
		results <- mgr.WaitFor(id)
		results <- mgr.Start(t.Context(), id, simpleWorker)
	}))

	must(t, assert.NoError(t, mgr.Start(t.Context(), "w", simpleWorker)))
	must(t, assert.NoError(t, mgr.Stop("w")))

	must(t, assert.ErrorIs(t, receive(t, results), octopus.ErrWorkerNotFound))
	must(t, assert.ErrorIs(t, receive(t, results), octopus.ErrWorkerNotFound))
	must(t, assert.NoError(t, receive(t, results)))
	must(t, assert.NoError(t, mgr.ShutdownAll()))
}

// --- Start rejects a nil worker function -------------------------------------

func TestStartNilFunc(t *testing.T) {
	t.Parallel()

	var hooks atomic.Int32
	mgr := octopus.NewOctopus(
		octopus.WithOnStart(func(string) { hooks.Add(1) }),
		octopus.WithOnStop(func(string, error) { hooks.Add(1) }),
	)

	err := mgr.Start(t.Context(), "w", nil)

	assert.ErrorIs(t, err, octopus.ErrNilWorkerFunc)
	assert.False(t, mgr.IsRunning("w"))
	must(t, assert.NoError(t, mgr.ShutdownAll()))
	assert.Zero(t, hooks.Load(), "no hook should run")
}

// --- A panic value that is an error stays reachable --------------------------

func TestPanicValueIsWrapped(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("sentinel")

	for name, tc := range map[string]struct {
		value   any
		message string
		wrapped bool
	}{
		"error":  {value: sentinel, message: "worker panicked: sentinel", wrapped: true},
		"string": {value: "boom", message: "worker panicked: boom", wrapped: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			exits := make(chan error, 1)
			mgr := octopus.NewOctopus(octopus.WithOnStop(func(_ string, err error) {
				exits <- err
			}))

			must(t, assert.NoError(t, mgr.Start(t.Context(), "w", func(octopus.Lifecycle) error {
				panic(tc.value)
			})))

			err := receive(t, exits)
			assert.ErrorIs(t, err, octopus.ErrWorkerPanicked)
			assert.EqualError(t, err, tc.message)
			assert.Equal(t, tc.wrapped, errors.Is(err, sentinel))
		})
	}
}
