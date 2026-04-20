package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkPostConcurrentReaders measures POST throughput with a
// population of concurrent readers issuing GROUP + XHDR in a loop.
// The benchmark exists to guard against regressions in the Approach C
// narrow-lock POST path: if a change re-introduces head-of-line
// blocking during write, this benchmark's per-op time should visibly
// climb.
//
// Correctness guardrails the reader goroutines enforce so a silent
// failure can't make the benchmark look successful:
//   - Every reader must dial. A dial failure fails the benchmark.
//   - Every reader must consume the server greeting before the POST
//     timer starts. (The first GROUP/XHDR round-trip happens after
//     the timer arms — readiness signals connection establishment, not
//     loop entry.) If any reader fails to reach that ready state, the
//     benchmark fails rather than measuring a degraded reader pool.
//   - Any protocol-read error before stop is signalled fails the
//     benchmark — otherwise a reader could silently die mid-run,
//     reducing the contention the benchmark claims to exercise.
//   - The POST loop validates each protocol response status code (340
//     prompt, 240 receipt). A server that started returning 4xx/5xx
//     would otherwise let the benchmark report misleading throughput
//     numbers from short-circuited POSTs.
func BenchmarkPostConcurrentReaders(b *testing.B) {
	dir, err := os.MkdirTemp("", "nntp-bench-*")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	if err := srv.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	defer func() { _ = srv.Stop() }()

	group := "bench.test"
	if err := srv.EnsureNewsgroups([]string{group}); err != nil {
		b.Fatal(err)
	}

	// Seed the group with one article so GROUP + XHDR have something
	// to return — otherwise XHDR replies with 420/423 variants that
	// aren't the reader path the benchmark intends to exercise.
	if _, err := srv.storeArticleMulti(
		[]string{group},
		"<bench-seed@honeycomb.local>",
		buildArticle("<bench-seed@honeycomb.local>", group, "seed"),
	); err != nil {
		b.Fatal(err)
	}

	const numReaders = 8
	var (
		wg      sync.WaitGroup
		ready   sync.WaitGroup
		stop    = make(chan struct{})
		failed  atomic.Bool
		readers atomic.Int32
	)

	fail := func(format string, args ...any) {
		// Only surface the first failure to avoid a storm of errors if
		// the server dies and every reader fails at once.
		if failed.CompareAndSwap(false, true) {
			b.Errorf(format, args...)
		}
	}

	ready.Add(numReaders)
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", srv.Addr())
			if err != nil {
				fail("reader %d: dial: %v", idx, err)
				ready.Done()
				return
			}
			defer func() { _ = conn.Close() }()

			// Watchdog: close the conn when stop fires so any
			// in-flight ReadString/Flush returns immediately. Without
			// this a server regression that wedged a read could hang
			// the benchmark indefinitely instead of failing it — the
			// stop-channel select at the top of the loop only fires
			// between iterations, not during a blocked syscall.
			watchdog := make(chan struct{})
			defer close(watchdog)
			go func() {
				select {
				case <-stop:
					_ = conn.Close()
				case <-watchdog:
				}
			}()

			r := bufio.NewReader(conn)
			w := bufio.NewWriter(conn)
			if _, err := r.ReadString('\n'); err != nil { // greeting
				fail("reader %d: read greeting: %v", idx, err)
				ready.Done()
				return
			}

			readers.Add(1)
			ready.Done()
			defer readers.Add(-1)

			for {
				select {
				case <-stop:
					return
				default:
				}

				if _, err := fmt.Fprintf(w, "GROUP %s\r\n", group); err != nil {
					if !isStopSignalled(stop) {
						fail("reader %d: GROUP write: %v", idx, err)
					}
					return
				}
				if err := w.Flush(); err != nil {
					if !isStopSignalled(stop) {
						fail("reader %d: GROUP flush: %v", idx, err)
					}
					return
				}
				if _, err := r.ReadString('\n'); err != nil {
					if !isStopSignalled(stop) {
						fail("reader %d: GROUP resp: %v", idx, err)
					}
					return
				}

				if _, err := fmt.Fprintf(w, "XHDR Message-ID 1-\r\n"); err != nil {
					if !isStopSignalled(stop) {
						fail("reader %d: XHDR write: %v", idx, err)
					}
					return
				}
				if err := w.Flush(); err != nil {
					if !isStopSignalled(stop) {
						fail("reader %d: XHDR flush: %v", idx, err)
					}
					return
				}
				if _, err := r.ReadString('\n'); err != nil { // status
					if !isStopSignalled(stop) {
						fail("reader %d: XHDR status: %v", idx, err)
					}
					return
				}
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						if !isStopSignalled(stop) {
							fail("reader %d: XHDR body: %v", idx, err)
						}
						return
					}
					if line == ".\r\n" {
						break
					}
				}
			}
		}(i)
	}

	// Wait for every reader to finish its connect handshake and enter
	// the GROUP/XHDR loop. If any reader failed to arm, fail out now
	// rather than run a benchmark with fewer than numReaders readers
	// and silently misreport the result.
	ready.Wait()
	if failed.Load() {
		close(stop)
		wg.Wait()
		b.FailNow()
	}
	if got := int(readers.Load()); got != numReaders {
		close(stop)
		wg.Wait()
		b.Fatalf("only %d/%d readers armed before POST loop", got, numReaders)
	}

	msgIDs := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		msgIDs[i] = buildArticle(fmt.Sprintf("<bench-%d@honeycomb.local>", i), group, "bench body")
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conn, err := net.Dial("tcp", srv.Addr())
		if err != nil {
			b.Fatal(err)
		}
		w := bufio.NewWriter(conn)
		r := bufio.NewReader(conn)
		if _, err := r.ReadString('\n'); err != nil {
			b.Fatalf("post greeting: %v", err)
		}

		if _, err := fmt.Fprintf(w, "POST\r\n"); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
		prompt, err := r.ReadString('\n')
		if err != nil {
			b.Fatalf("post 340: %v", err)
		}
		if !strings.HasPrefix(prompt, "340") {
			b.Fatalf("post 340: server replied %q (want 340 prompt)", strings.TrimRight(prompt, "\r\n"))
		}
		if err := writeDotBody(w, msgIDs[i]); err != nil {
			b.Fatalf("post body: %v", err)
		}
		receipt, err := r.ReadString('\n')
		if err != nil {
			b.Fatalf("post 240: %v", err)
		}
		if !strings.HasPrefix(receipt, "240") {
			b.Fatalf("post 240: server replied %q (want 240 receipt)", strings.TrimRight(receipt, "\r\n"))
		}
		_ = conn.Close()

		// Mid-run readers-population check: a silent reader exit
		// would drop contention on the write lock and skew the
		// measurement. Sample every 256 ops so the check itself
		// doesn't dominate the loop.
		if i > 0 && i%256 == 0 {
			if got := int(readers.Load()); got != numReaders {
				b.Fatalf("reader pool shrank mid-run: %d/%d", got, numReaders)
			}
		}
	}
	b.StopTimer()

	close(stop)
	wg.Wait()
	if failed.Load() {
		b.FailNow()
	}
}

// isStopSignalled reports whether stop has been closed. Readers use
// this to distinguish a benign read-after-close from a bug worth
// failing the benchmark over.
func isStopSignalled(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}
