# Octopus

[![Go Version](https://img.shields.io/badge/Go-1.25%2B-blue)](https://go.dev/)
[![Test Status](https://github.com/alex-cos/octopus/actions/workflows/test.yml/badge.svg)](https://github.com/alex-cos/octopus/actions/workflows/test.yml)
[![Codecov](https://codecov.io/gh/alex-cos/octopus/branch/main/graph/badge.svg)](https://codecov.io/gh/alex-cos/octopus)
[![Lint Status](https://github.com/alex-cos/octopus/actions/workflows/lint.yml/badge.svg)](https://github.com/alex-cos/octopus/actions/workflows/lint.yml)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)
[![Go Report Card](https://goreportcard.com/badge/github.com/alex-cos/octopus)](https://goreportcard.com/report/github.com/alex-cos/octopus)

A thread-safe goroutine lifecycle manager for Go applications. Inspired by the [Tomb](https://github.com/go-tomb/tomb) package, octopus adds support for hot starting and stopping of individual goroutines at runtime, while maintaining the ability to perform a full graceful shutdown.

![octopus](/octopus.png)

## Features

- **Named worker goroutines** with unique identifiers
- **Hot start/stop**: dynamically add or remove workers at runtime
- **ShutdownAll**: gracefully stop every running worker at once
- **Per-worker timeout** for `Stop` and **global timeout** for `ShutdownAll`
- **Automatic panic recovery** with stack trace logging
- **Thread-safe**: all methods can be called from any goroutine
- **Integration** with `context.Context` and `log/slog`
- **Observability** with hooks for start/stop events

## Installation

```bash
go get github.com/alex-cos/octopus
```

## Requirements

- Go 1.25 or later

## Quick Start

```go
package main

import (
  "context"
  "log/slog"
  "time"

  "github.com/alex-cos/octopus"
)

func main() {
  ctx := context.Background()

  mgr := octopus.NewOctopus(
    octopus.WithGlobalTimeout(30*time.Second),
    octopus.WithLogger(slog.Default()),
  )

  // Start a worker
  mgr.Start(ctx, "poller", func(lc octopus.Lifecycle) error {
    for {
      select {
      case <-lc.Done():
        return nil
      case <-time.After(time.Second):
        lc.Logger().Info("polling...")
      }
    }
  }, octopus.WithWorkerTimeout(5*time.Second))

  // Hot-stop a single worker
  mgr.Stop("poller")

  // Shut everything down
  mgr.ShutdownAll()
  mgr.Wait()
}
```

## Usage

### Creating a Manager

```go
mgr := octopus.NewOctopus()
```

With options:

```go
mgr := octopus.NewOctopus(
    octopus.WithGlobalTimeout(30*time.Second),
    octopus.WithLogger(myLogger),
)
```

### Starting Workers

```go
err := mgr.Start(ctx, "worker-id", func(lc octopus.Lifecycle) error {
    for {
        select {
        case <-lc.Done():
            return nil
        case job := <-jobs:
            handle(job)
        }
    }
}, octopus.WithWorkerTimeout(10*time.Second))
```

### Using the Worker Context

`lc.Context()` returns a `context.Context` derived from the one given to `Start`. Pass it to blocking calls so that stopping the worker interrupts them:

```go
err := mgr.Start(ctx, "fetcher", func(lc octopus.Lifecycle) error {
    req, err := http.NewRequestWithContext(lc.Context(), http.MethodGet, url, nil)
    if err != nil {
        return err
    }

    resp, err := http.DefaultClient.Do(req)
    if err != nil {
        if lc.IsStopping() {
            return nil // interrupted by Stop or ShutdownAll
        }
        return err
    }

    return resp.Body.Close()
})
```

The context is cancelled as soon as the worker has to stop. Cleanup that runs after that point needs its own context, for instance `context.WithoutCancel(lc.Context())` with a timeout.

### Stopping a Single Worker

```go
err := mgr.Stop("worker-id")
```

`Stop` waits for the worker and its `OnStop` hook, up to the worker timeout. On `ErrStopTimeout`, the worker is removed from the registry but its goroutine may still be running: its ID can be reused.

### Graceful Shutdown of All Workers

```go
err := mgr.ShutdownAll()
mgr.Wait()
```

`ShutdownAll` is bounded by the global timeout only; worker timeouts apply to `Stop`. On `ErrShutdownTimeout`, some goroutines may still be running.

### Advanced Usage: HTTP Servers

Octopus works particularly well with HTTP servers that need graceful shutdown.
The `Serve` helper function wraps an `http.Server` to properly handle lifecycle events:

```go
// Serve returns a WorkerFunc for graceful HTTP server shutdown.
func Serve(s *http.Server) octopus.WorkerFunc {
    return func(lc octopus.Lifecycle) error {
        errCh := make(chan error, 1)
        go func() { errCh <- s.ListenAndServe() }()

        select {
        case err := <-errCh:
            if errors.Is(err, http.ErrServerClosed) {
                return nil
            }
            return err
        case <-lc.Done():
            ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
            defer cancel()
            return s.Shutdown(ctx)
        }
    }
}

srv := &http.Server{
    Addr:              ":8080",
    Handler:           router,
    ReadHeaderTimeout: 10 * time.Second,
}

mgr := octopus.NewOctopus(
    octopus.WithGlobalTimeout(20*time.Second),
    octopus.WithLogger(slog.Default()),
)

if err := mgr.Start(context.Background(), "webserver", Serve(srv), octopus.WithWorkerTimeout(15*time.Second)); err != nil {
    panic(err)
}

// Later, during shutdown:
mgr.ShutdownAll()
mgr.Wait()
```

### Querying Worker State

```go
// Check if a specific worker is running
running := mgr.IsRunning("worker-id")

// Get list of all running worker IDs (sorted)
ids := mgr.Workers()

// Get the count of running workers
count := mgr.Alive()

// Get the start time of a running worker
info, err := mgr.WorkerInfo("worker-id")

// Block until a running worker exits, then get its error
err = mgr.WaitFor("worker-id")
```

A worker leaves the registry as soon as it exits. `WorkerInfo` and `WaitFor` then return `ErrWorkerNotFound`, so use `WithOnStop` to observe how every worker ended.

### Hooks

```go
mgr := octopus.NewOctopus(
    octopus.WithOnStart(func(id string) {
        log.Printf("%s started", id)
    }),
    octopus.WithOnStop(func(id string, err error) {
        log.Printf("%s stopped: %v", id, err)
    }),
)
```

- `OnStart` runs synchronously in `Start`, before the worker is launched. It must not wait for that worker (`Stop`, `WaitFor`, `ShutdownAll`).
- `OnStop` runs before `Stop` and `WaitFor` return, so its duration counts against the worker timeout. It must not call `ShutdownAll`.
- A panic in a hook is recovered and logged.

## API Reference

### Manager Methods

| Method | Description |
| --- | --- |
| `Start(ctx, id, fn, opts...)` | Start a named worker goroutine |
| `Stop(id)` | Gracefully stop a single worker |
| `ShutdownAll()` | Gracefully stop all workers |
| `Wait()` | Block until `ShutdownAll` has completed |
| `IsRunning(id)` | Check if a worker is running |
| `Workers()` | Get sorted list of running worker IDs |
| `Alive()` | Get count of running workers |
| `WorkerInfo(id)` | Get the state of a running worker |
| `WaitFor(id)` | Block until a worker exits and get its error |

### Manager Options

| Option | Description | Default |
| --- | --- | --- |
| `WithGlobalTimeout(d)` | Max duration for `ShutdownAll` | 30s |
| `WithLogger(l)` | Logger for manager and workers | `slog.Default()` |
| `WithOnStart(fn)` | Hook called when a worker starts | none |
| `WithOnStop(fn)` | Hook called when a worker stops | none |

### Worker Options

| Option | Description | Default |
| --- | --- | --- |
| `WithWorkerTimeout(d)` | Max duration for `Stop` | 10s |

### Lifecycle Interface

| Method | Description |
| --- | --- |
| `Context()` | `context.Context` cancelled when `Done()` is closed |
| `Done()` | Channel closed when worker should stop, or once it has returned |
| `Err()` | Reason for lifecycle ending (nil if not closed) |
| `IsStopping()` | Whether a stop has been requested |
| `Logger()` | Pre-configured `*slog.Logger` with worker ID |

### Errors

| Error | Description |
| --- | --- |
| `ErrWorkerAlreadyRunning` | Worker ID is already in use |
| `ErrWorkerNotFound` | No worker with the given ID exists |
| `ErrManagerShutdown` | Manager has been shut down, no new workers allowed |
| `ErrNilWorkerFunc` | `Start` was called with a nil worker function |
| `ErrWorkerPanicked` | A worker goroutine panicked; a panic value that is an error is wrapped too |
| `ErrShutdownTimeout` | Global shutdown timeout exceeded |
| `ErrStopTimeout` | Individual worker stop timeout exceeded |
