package octopus

import "errors"

var (
	// ErrWorkerAlreadyRunning is returned when Start is called with an ID
	// that is already registered and running.
	ErrWorkerAlreadyRunning = errors.New("worker already running")

	// ErrWorkerNotFound is returned when Stop or a query targets a worker ID
	// that does not exist in the manager's registry.
	ErrWorkerNotFound = errors.New("worker not found")

	// ErrManagerShutdown is returned when Start is called after ShutdownAll
	// has been initiated. No new workers can be registered after shutdown.
	ErrManagerShutdown = errors.New("manager is shut down")

	// ErrNilWorkerFunc is returned when Start is called with a nil WorkerFunc.
	ErrNilWorkerFunc = errors.New("worker function is nil")

	// ErrWorkerPanicked indicates that a worker goroutine panicked.
	// The panic value is part of the error message. If it is itself an error, it
	// is also wrapped, so that errors.Is and errors.As can match it.
	ErrWorkerPanicked = errors.New("worker panicked")

	// ErrShutdownTimeout is returned by ShutdownAll when the global timeout
	// expires before all workers have terminated gracefully.
	ErrShutdownTimeout = errors.New("shutdown timeout exceeded")

	// ErrStopTimeout is returned by Stop when the individual worker timeout
	// expires before the worker has terminated gracefully.
	ErrStopTimeout = errors.New("stop timeout exceeded for worker")
)
