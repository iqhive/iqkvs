package main

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	filedriver "github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/memory"
)

// workload is one thing a soak can run.
type workload struct {
	Name  string
	About string
	// Gauge says what the workload's gauge counts.
	Gauge string
	// Run drives the workload until ctx ends, closes everything it opened,
	// and returns. An error is a failure of the workload itself; a broken
	// invariant is reported through env.fail and the run goes on.
	Run func(ctx context.Context, e *env) error
}

// workloads lists every workload, in the order -list prints them.
func workloads() []workload {
	return []workload{
		{
			Name: "memory-ttl-churn",
			About: "both memory engines under writes with short expiries, reads and deletes, " +
				"with the sweeper reclaiming behind them; everything must be reclaimed at the end",
			Gauge: "entries both engines hold, expired or not, as Stats reports them",
			Run:   memoryTTLChurn,
		},
		{
			Name: "memory-watch-churn",
			About: "both memory engines under writes while subscribers come and go, " +
				"some reading every event and some too slow to; every subscription must end",
			Gauge: "subscriptions open, as Stats reports them",
			Run:   memoryWatchChurn,
		},
		{
			Name: "file-churn",
			About: "driver/file under writes with short expiries, reads and deletes, " +
				"with Sweep called on a timer; every descriptor must be closed and every expired file removed",
			Gauge: "value files in the store's directory",
			Run:   fileChurn,
		},
	}
}

func findWorkload(name string) (workload, bool) {
	for _, w := range workloads() {
		if w.Name == name {
			return w, true
		}
	}
	return workload{}, false
}

// churnKeys is the keyspace the churn workloads write into. It bounds what a
// store can hold, which is the invariant the gauge is checked against.
const churnKeys = 1 << 15

// maxTTL is the longest expiry the churn workloads set, and so how long the
// drain at the end waits before requiring everything to be gone.
const maxTTL = time.Second

// values is a block the workloads slice their values from, so that writing a
// value costs no allocation of the workload's own.
func values() []byte {
	b := make([]byte, 4096)
	for i := range b {
		b[i] = byte('a' + i%26)
	}
	return b
}

// churnStore is what the TTL churn needs of a memory engine.
type churnStore interface {
	iqkvs.Store
	iqkvs.TTLWriter
	Stats() iqkvs.Stats
	Sweep()
	Close() error
}

func memoryConfig() memory.Config {
	return memory.Config{Expiration: memory.ExpirationConfig{SweepInterval: 100 * time.Millisecond}}
}

// memoryTTLChurn drives both engines with a mix of expiring writes, reads and
// deletes over a fixed keyspace.
//
// Every write expires within a second, so at any moment most of what was
// written is dead, and the store's size is whatever the sweeper has not yet
// reclaimed. A sweeper that falls behind shows as the gauge and the heap
// climbing; one that never reclaims some class of entry shows at the end,
// when the writers stop and everything has to go.
func memoryTTLChurn(ctx context.Context, e *env) error {
	stores := []churnStore{memory.NewReadMostly(memoryConfig()), memory.NewBalanced(memoryConfig())}
	defer func() {
		for _, s := range stores {
			_ = s.Close()
		}
	}()
	gauge := func() int64 {
		var n int64
		for _, s := range stores {
			n += s.Stats().Entries
		}
		return n
	}

	vals := values()
	var wg sync.WaitGroup
	for w := range e.procs {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 0x50a4))
			bg := context.Background()
			for i := 0; ctx.Err() == nil; i++ {
				s := stores[i%len(stores)]
				key := "k" + strconv.Itoa(r.IntN(churnKeys))
				var err error
				switch n := r.IntN(100); {
				case n < 70:
					ttl := time.Duration(1+r.IntN(int(maxTTL/time.Millisecond))) * time.Millisecond
					err = s.SetTTL(bg, key, vals[:16+r.IntN(1024)], ttl)
				case n < 95:
					_, _, err = s.Get(bg, key)
				default:
					err = s.Delete(bg, key)
				}
				if err != nil {
					e.fail("%T: an operation failed: %v", s, err)
					return
				}
				e.ops.Add(1)
			}
		})
	}
	wg.Go(func() {
		t := time.NewTicker(250 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				n := gauge()
				e.gauge.Store(n)
				if n > int64(len(stores))*churnKeys {
					e.fail("the engines hold %d entries over a keyspace of %d each", n, churnKeys)
				}
			}
		}
	})
	wg.Wait()

	// The drain. Nothing is written now, every expiry has passed within a
	// second, and the sweeper runs ten times a second; what is left after
	// that is something it does not reclaim.
	time.Sleep(maxTTL + time.Second)
	deadline := time.Now().Add(30 * time.Second)
	for gauge() > 0 && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	if n := gauge(); n > 0 {
		e.fail("%d entries were still held %s after the last write, all of them expired", n, maxTTL+31*time.Second)
	}
	e.gauge.Store(gauge())
	return nil
}

// watchStore is what the watch churn needs of a memory engine.
type watchStore interface {
	iqkvs.Store
	iqkvs.Watcher
	Stats() iqkvs.Stats
	Close() error
}

// memoryWatchChurn writes continuously while subscribers open and close
// against both engines. Half the subscribers read every event and half read
// one in a while, so the drop-oldest path runs as much as the delivery path.
// A subscription that outlives its context, or a ring that is never
// released, shows as the gauge or the goroutine count climbing.
func memoryWatchChurn(ctx context.Context, e *env) error {
	stores := []watchStore{memory.NewReadMostly(memoryConfig()), memory.NewBalanced(memoryConfig())}
	defer func() {
		for _, s := range stores {
			_ = s.Close()
		}
	}()
	gauge := func() int64 {
		var n int64
		for _, s := range stores {
			n += s.Stats().Watchers
		}
		return n
	}

	vals := values()
	writers := max(e.procs/2, 1)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 0x3a7c))
			bg := context.Background()
			for i := 0; ctx.Err() == nil; i++ {
				s := stores[i%len(stores)]
				key := "w" + strconv.Itoa(r.IntN(4096)) + "/" + strconv.Itoa(r.IntN(16))
				var err error
				switch r.IntN(10) {
				case 0:
					err = s.Delete(bg, key)
				default:
					err = s.Set(bg, key, vals[:16+r.IntN(256)])
				}
				if err != nil {
					e.fail("%T: a write failed: %v", s, err)
					return
				}
				e.ops.Add(1)
			}
		})
	}
	for w := range max(e.procs-writers, 1) {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 0x77a1))
			for i := 0; ctx.Err() == nil; i++ {
				s := stores[i%len(stores)]
				life := time.Duration(10+r.IntN(190)) * time.Millisecond
				sub, cancel := context.WithTimeout(ctx, life)
				slow := r.IntN(2) == 0
				opts := iqkvs.WatchOptions{Prefix: "w" + strconv.Itoa(r.IntN(10)), WithValues: r.IntN(2) == 0, Buffer: 64}
				for _, err := range s.Watch(sub, opts) {
					if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
						e.fail("%T: a subscription ended with %v", s, err)
						break
					}
					e.ops.Add(1)
					if slow {
						time.Sleep(time.Millisecond)
					}
				}
				cancel()
			}
		})
	}
	wg.Go(func() {
		t := time.NewTicker(250 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				e.gauge.Store(gauge())
			}
		}
	})
	wg.Wait()

	deadline := time.Now().Add(10 * time.Second)
	for gauge() > 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if n := gauge(); n > 0 {
		e.fail("%d subscriptions were still open ten seconds after every subscriber's context ended", n)
	}
	e.gauge.Store(gauge())
	return nil
}

// fileKeys is the file churn's keyspace. It is smaller than the memory one
// because every key is a file.
const fileKeys = 4096

// fileChurn drives driver/file the way memoryTTLChurn drives the engines,
// with Sweep on a timer because the file driver reclaims only when asked.
// Every operation opens and closes descriptors, so one path that forgets to
// close shows as the descriptor count climbing; the store is opened without
// fsync because the soak is about what the driver holds open, not about the
// disk, and a soak that wore the disk out would be testing the wrong thing.
func fileChurn(ctx context.Context, e *env) error {
	dir, err := os.MkdirTemp("", "iqkvs-soak-file-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	noSync := false
	s, err := filedriver.Open(ctx, filedriver.Config{Dir: dir, Sync: &noSync})
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()

	files := func() int64 {
		var n int64
		_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
			// The lock and the manifest are the store's own; a partial file
			// left by a write is counted, because one that is never removed
			// is exactly what this is looking for.
			if err == nil && d.Type().IsRegular() && d.Name() != "LOCK" && d.Name() != "MANIFEST" {
				n++
			}
			return nil
		})
		return n
	}

	vals := values()
	var wg sync.WaitGroup
	for w := range e.procs {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 0xf11e))
			bg := context.Background()
			for ctx.Err() == nil {
				key := "f" + strconv.Itoa(r.IntN(fileKeys))
				var err error
				switch n := r.IntN(100); {
				case n < 60:
					ttl := time.Duration(1+r.IntN(int(maxTTL/time.Millisecond))) * time.Millisecond
					err = s.SetTTL(bg, key, vals[:16+r.IntN(1024)], ttl)
				case n < 90:
					_, _, err = s.Get(bg, key)
				default:
					err = s.Delete(bg, key)
				}
				if err != nil {
					e.fail("an operation failed: %v", err)
					return
				}
				e.ops.Add(1)
			}
		})
	}
	wg.Go(func() {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if _, err := s.Sweep(context.Background()); err != nil {
					e.fail("Sweep failed: %v", err)
				}
				n := files()
				e.gauge.Store(n)
				if n > fileKeys+int64(e.procs) {
					// A write in flight may hold a temporary file beside the one it
					// replaces, so the bound allows one per writer.
					e.fail("the directory holds %d files over a keyspace of %d", n, fileKeys)
				}
			}
		}
	})
	wg.Wait()

	// A second more than the longest expiry, because driver/file rounds a
	// deadline up to the whole second it falls in so that no key expires early,
	// and a key written in the last moments can outlive its expiry by up to that.
	time.Sleep(maxTTL + time.Second + 100*time.Millisecond)
	if _, err := s.Sweep(context.Background()); err != nil {
		e.fail("the last Sweep failed: %v", err)
	}
	n, err := s.Len(context.Background())
	if err != nil {
		e.fail("Len failed: %v", err)
	}
	if n != 0 {
		e.fail("the store still reports %d keys after every expiry had passed and a sweep", n)
	}
	if f := files(); f != 0 {
		e.fail("%d files were left in the directory after every expiry had passed and a sweep", f)
	}
	e.gauge.Store(files())
	return nil
}
