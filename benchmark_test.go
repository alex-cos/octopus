package octopus_test

import (
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alex-cos/octopus"
)

func quietBenchmarkManager() *octopus.Octopus {
	return octopus.NewOctopus(
		octopus.WithGlobalTimeout(30*time.Second),
		octopus.WithLogger(slog.New(slog.DiscardHandler)),
	)
}

func simpleBenchmarkWorker(lc octopus.Lifecycle) error {
	<-lc.Done()
	return nil
}

func BenchmarkStartStop(b *testing.B) {
	mgr := quietBenchmarkManager()
	ctx := b.Context()

	b.ResetTimer()
	for i := range b.N {
		id := fmt.Sprintf("w-%d", i)
		if err := mgr.Start(ctx, id, simpleBenchmarkWorker); err != nil {
			b.Fatal(err)
		}
		if err := mgr.Stop(id); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := mgr.ShutdownAll(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkConcurrentStartStop(b *testing.B) {
	mgr := quietBenchmarkManager()
	ctx := b.Context()

	// IDs are unique across goroutines, so that each iteration measures a
	// successful Start and Stop.
	var next atomic.Uint64

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := fmt.Sprintf("w-%d", next.Add(1))
			if err := mgr.Start(ctx, id, simpleBenchmarkWorker); err != nil {
				b.Error(err)
				return
			}
			if err := mgr.Stop(id); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	if err := mgr.ShutdownAll(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkShutdownAll(b *testing.B) {
	ctx := b.Context()

	for range b.N {
		mgr := quietBenchmarkManager()
		for j := range 100 {
			id := fmt.Sprintf("w-%d", j)
			if err := mgr.Start(ctx, id, simpleBenchmarkWorker); err != nil {
				b.Fatal(err)
			}
		}
		if err := mgr.ShutdownAll(); err != nil {
			b.Fatal(err)
		}
		mgr.Wait()
	}
}
