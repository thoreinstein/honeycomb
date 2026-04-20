package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
)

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

	// Readers perform XHDR or ARTICLE commands.
	const numReaders = 8
	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := net.Dial("tcp", srv.Addr())
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			r := bufio.NewReader(conn)
			w := bufio.NewWriter(conn)
			_, _ = r.ReadString('\n') // greeting

			for {
				select {
				case <-stop:
					return
				default:
					// Select group
					if _, err := fmt.Fprintf(w, "GROUP %s\r\n", group); err != nil {
						return
					}
					_ = w.Flush()
					_, _ = r.ReadString('\n')

					// XHDR
					if _, err := fmt.Fprintf(w, "XHDR Message-ID 1-\r\n"); err != nil {
						return
					}
					_ = w.Flush()
					_, _ = r.ReadString('\n')
					for {
						line, err := r.ReadString('\n')
						if err != nil || line == ".\r\n" {
							break
						}
					}
				}
			}
		}()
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
		_, _ = r.ReadString('\n')

		if _, err := fmt.Fprintf(w, "POST\r\n"); err != nil {
			b.Fatal(err)
		}
		_ = w.Flush()
		_, _ = r.ReadString('\n')
		_ = writeDotBody(w, msgIDs[i])
		_, _ = r.ReadString('\n')
		_ = conn.Close()
	}
	b.StopTimer()

	close(stop)
	wg.Wait()
}
