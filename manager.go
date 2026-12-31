package octopus

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Octopus is a thread-safe goroutine lifecycle manager. It allows
// starting and stopping named worker goroutines at runtime (hot start/stop),
// while also supporting a complete ShutdownAll to terminate everything.
// All public methods are safe for concurrent use.
type Octopus struct {
	mu        sync.RWMutex
	workers   map[string]*workerEntry
	config    managerConfig
	shutdown  atomic.Bool
	wg        sync.WaitGroup
	logger    *slog.Logger
	shutdownC chan struct{} // closed when ShutdownAll completes
	once      sync.Once     // ensures ShutdownAll runs only once
}

// NewOctopus creates a new Octopus. Each worker gets its parent context from the
// call to Start: cancelling that context sends the worker a cancellation signal.
func NewOctopus(opts ...ManagerOption) *Octopus {
	cfg := defaultManagerConfig()
	for _, opt := range opts {
		opt(&cfg)
	}

	return &Octopus{
		workers:   make(map[string]*workerEntry),
		config:    cfg,
		logger:    cfg.logger.With("component", "octopus"),
		shutdownC: make(chan struct{}),
	}
}

// Start registers and launches a new worker goroutine with the given ID.
// If a worker with the same ID is already running, ErrWorkerAlreadyRunning
// is returned. If the manager has been shut down, ErrManagerShutdown is returned.
// If fn is nil, ErrNilWorkerFunc is returned.
func (m *Octopus) Start(ctx context.Context, id string, fn WorkerFunc, opts ...WorkerOption) error {
	if fn == nil {
		return fmt.Errorf("%w: cannot start %q", ErrNilWorkerFunc, id)
	}

	if m.shutdown.Load() {
		return fmt.Errorf("%w: cannot start %q", ErrManagerShutdown, id)
	}

	wcfg := defaultWorkerConfig()
	for _, opt := range opts {
		opt(&wcfg)
	}

	entry, err := m.register(ctx, id, fn, wcfg)
	if err != nil {
		return err
	}

	m.logger.Info("worker starting", "worker", id)

	// The hook runs without the lock held so that it can call the manager.
	if m.config.onStart != nil {
		m.runHook("onStart", id, func() { m.config.onStart(id) })
	}

	go m.runWorker(entry)

	return nil
}

// register adds a new worker entry to the registry and accounts for it in the
// wait group. The caller must launch runWorker with the returned entry.
func (m *Octopus) register(ctx context.Context, id string, fn WorkerFunc, wcfg workerConfig) (*workerEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Double-check shutdown under lock to prevent race with ShutdownAll.
	if m.shutdown.Load() {
		return nil, fmt.Errorf("%w: cannot start %q", ErrManagerShutdown, id)
	}

	if _, exists := m.workers[id]; exists {
		return nil, fmt.Errorf("%w: %q", ErrWorkerAlreadyRunning, id)
	}

	workerCtx, workerCancel := context.WithCancel(ctx) // nolint: gosec
	workerLogger := m.logger.With("worker", id)
	lc := newWorkerLifecycle(workerCtx, workerLogger)

	entry := &workerEntry{
		id:        id,
		fn:        fn,
		cancel:    workerCancel,
		lifecycle: lc,
		config:    wcfg,
		done:      make(chan struct{}),
		startedAt: time.Now(),
	}

	m.workers[id] = entry
	m.wg.Add(1)

	return entry, nil
}

// Stop gracefully stops a running worker identified by its ID. It signals the
// worker to stop and waits up to the worker's configured timeout for it to
// finish. If the worker does not exist, ErrWorkerNotFound is returned. If the
// timeout is exceeded, ErrStopTimeout is returned (the worker's context is
// still cancelled but the goroutine may linger).
func (m *Octopus) Stop(id string) error {
	m.mu.RLock()
	entry, exists := m.workers[id]
	m.mu.RUnlock()

	if !exists {
		return fmt.Errorf("%w: %q", ErrWorkerNotFound, id)
	}

	m.logger.Info("worker stopping", "worker", id)

	// Mark as stopping so the worker can distinguish graceful stop from
	// parent context cancellation.
	entry.lifecycle.markStopping()
	entry.cancel()

	// Wait for the worker goroutine to finish, with timeout.
	select {
	case <-entry.done:
		m.logger.Info("worker stopped", "worker", id)
		return nil
	case <-time.After(entry.config.timeout):
		m.logger.Warn("worker stop timeout exceeded",
			"worker", id,
			"timeout", entry.config.timeout,
		)
		// Remove from registry even on timeout — the goroutine is orphaned.
		m.unregister(entry)
		return fmt.Errorf("%w: %q after %v", ErrStopTimeout, id, entry.config.timeout)
	}
}

// ShutdownAll initiates a graceful shutdown of all running workers. It signals
// every registered worker to stop and waits for them to finish, up to the global
// timeout. Individual worker timeouts apply to Stop only. If the global timeout
// expires, ErrShutdownTimeout is returned and the remaining goroutines may still
// be running.
//
// A worker removed from the registry after a Stop timeout is not signalled again.
// ShutdownAll waits for it only if other workers are still registered.
//
// The shutdown runs only once: later calls return nil, after waiting for the
// first one to complete. After ShutdownAll is called, no new workers can be
// started.
func (m *Octopus) ShutdownAll() error {
	var shutdownErr error

	m.once.Do(func() {
		m.shutdown.Store(true)
		m.logger.Info("shutdown initiated")

		// Snapshot the current worker IDs under read lock.
		m.mu.RLock()
		ids := make([]string, 0, len(m.workers))
		for id := range m.workers {
			ids = append(ids, id)
		}
		m.mu.RUnlock()

		if len(ids) == 0 {
			m.logger.Info("shutdown complete (no workers)")
			close(m.shutdownC)
			return
		}

		m.logger.Info("shutting down workers", "count", len(ids))

		// Signal all workers to stop in parallel.
		m.mu.RLock()
		for _, id := range ids {
			if entry, ok := m.workers[id]; ok {
				entry.lifecycle.markStopping()
				entry.cancel()
			}
		}
		m.mu.RUnlock()

		// Wait for all workers to finish, with global timeout as safety net.
		allDone := make(chan struct{})
		go func() {
			m.wg.Wait()
			close(allDone)
		}()

		select {
		case <-allDone:
			m.logger.Info("shutdown complete", "workers_stopped", len(ids))
		case <-time.After(m.config.globalTimeout):
			m.logger.Error("shutdown timeout exceeded, workers may still be running",
				"timeout", m.config.globalTimeout,
			)
			shutdownErr = fmt.Errorf("%w: after %v", ErrShutdownTimeout, m.config.globalTimeout)
		}

		// Clear the registry regardless of outcome so Workers()/IsRunning()
		// don't report phantom workers.
		m.mu.Lock()
		clear(m.workers)
		m.mu.Unlock()

		close(m.shutdownC)
	})

	return shutdownErr
}

// Wait blocks until ShutdownAll has completed. It blocks forever if ShutdownAll
// is never called. If ShutdownAll timed out, some goroutines may still be running
// when Wait returns.
func (m *Octopus) Wait() {
	<-m.shutdownC
}

// IsRunning reports whether a worker with the given ID is currently running.
func (m *Octopus) IsRunning(id string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, exists := m.workers[id]
	return exists
}

// Workers returns a sorted list of all currently running worker IDs.
func (m *Octopus) Workers() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.workers))
	for id := range m.workers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// Alive returns the number of currently running workers.
func (m *Octopus) Alive() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.workers)
}

// WorkerInfo returns the state information for a registered worker. It returns
// ErrWorkerNotFound if no worker is registered under this ID, including when it
// has already exited. StoppedAt and Err are therefore almost always zero: use
// WithOnStop to observe how a worker ended.
func (m *Octopus) WorkerInfo(id string) (WorkerInfo, error) {
	m.mu.RLock()
	entry, exists := m.workers[id]
	m.mu.RUnlock()

	if exists {
		return entry.getInfo(), nil
	}

	return WorkerInfo{}, fmt.Errorf("%w: %q", ErrWorkerNotFound, id)
}

// WaitFor blocks until the worker with the given ID exits and its onStop hook has
// run, then returns its exit error (if any). It returns ErrWorkerNotFound if the
// worker is not registered, even if it ran and failed just before the call.
// Useful for monitoring specific workers or synchronizing on their completion.
func (m *Octopus) WaitFor(id string) error {
	m.mu.RLock()
	entry, exists := m.workers[id]
	m.mu.RUnlock()

	if !exists {
		return fmt.Errorf("%w: %q", ErrWorkerNotFound, id)
	}

	<-entry.done
	return entry.getErr()
}

// unregister removes the entry from the registry, unless its ID has since been
// taken by another worker.
func (m *Octopus) unregister(e *workerEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.workers[e.id] == e {
		delete(m.workers, e.id)
	}
}

// runHook calls a user hook and logs its panic instead of propagating it.
func (m *Octopus) runHook(name, id string, hook func()) {
	defer func() {
		if r := recover(); r != nil {
			m.logger.Error("hook panicked",
				"hook", name,
				"worker", id,
				"panic", r,
				"stack", string(debug.Stack()),
			)
		}
	}()

	hook()
}

// panicError turns a recovered panic value into an error matching
// ErrWorkerPanicked. A value that is itself an error is wrapped too.
func panicError(value any) error {
	if err, ok := value.(error); ok {
		return fmt.Errorf("%w: %w", ErrWorkerPanicked, err)
	}
	return fmt.Errorf("%w: %v", ErrWorkerPanicked, value)
}

// runWorker is the internal goroutine wrapper that executes the worker function
// with panic recovery and automatic cleanup.
func (m *Octopus) runWorker(e *workerEntry) {
	defer m.wg.Done()
	defer func() {
		if r := recover(); r != nil {
			stack := debug.Stack()
			m.logger.Error("worker panicked",
				"worker", e.id,
				"panic", r,
				"stack", string(stack),
			)
			e.setErr(panicError(r))
		}

		// Release the worker context, whatever the reason for the exit.
		e.cancel()
		e.setStoppedAt(time.Now())
		m.unregister(e)

		// Call onStop hook after cleanup.
		if m.config.onStop != nil {
			m.runHook("onStop", e.id, func() { m.config.onStop(e.id, e.getErr()) })
		}

		// Close done last: whoever waits on this worker resumes only once the
		// cleanup is complete.
		close(e.done)
	}()

	err := e.fn(e.lifecycle)
	if err != nil {
		e.setErr(err)
		m.logger.Error("worker exited with error", "worker", e.id, "error", err)
	} else {
		m.logger.Debug("worker exited cleanly", "worker", e.id)
	}
}
