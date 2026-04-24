package nntp

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serveOnce runs a simple fake NNTP server using the server-side of a net.Pipe.
// The fn callback performs the server-side protocol exchange and should close
// serverConn when done. Errors from fn are sent on the returned channel.
func serveOnce(t *testing.T, fn func(rw *bufio.ReadWriter) error) (clientConn net.Conn, errCh <-chan error) {
	t.Helper()
	clientConn, serverConn := net.Pipe()

	ch := make(chan error, 1)
	go func() {
		defer serverConn.Close() //nolint:errcheck
		rw := bufio.NewReadWriter(bufio.NewReader(serverConn), bufio.NewWriter(serverConn))
		ch <- fn(rw)
	}()
	return clientConn, ch
}

// sendLine writes a CRLF-terminated line to the writer and flushes.
func sendLine(rw *bufio.ReadWriter, line string) error {
	if _, err := fmt.Fprintf(rw, "%s\r\n", line); err != nil {
		return err
	}
	return rw.Flush()
}

// readLine reads a CRLF-terminated line from the reader, stripping the CRLF.
func readLineFrom(rw *bufio.ReadWriter) (string, error) {
	line, err := rw.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func TestConnect(t *testing.T) {
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		return sendLine(rw, "200 ready")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)
	assert.NotNil(t, c)
	_ = c.Close()

	// Drain any server error (server closed after greeting, which is fine).
	<-errCh
}

func TestConnect_BadGreeting(t *testing.T) {
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		return sendLine(rw, "500 error")
	})

	c, err := NewClient(conn)
	assert.Nil(t, c)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unexpected greeting")

	<-errCh
}

func TestGroup(t *testing.T) {
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		// Send greeting.
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		// Read GROUP command.
		line, err := readLineFrom(rw)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(line, "GROUP ") {
			return fmt.Errorf("expected GROUP command, got: %q", line)
		}
		// Respond with 211.
		if err := sendLine(rw, "211 1 1 1 "+strings.TrimPrefix(line, "GROUP ")); err != nil {
			return err
		}
		// Read QUIT.
		_, _ = readLineFrom(rw)
		return sendLine(rw, "205 bye")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	count, first, last, err := c.Group("honeycomb.test.pipeline.refine")
	assert.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.Equal(t, 1, first)
	assert.Equal(t, 1, last)

	_ = c.Close()
	<-errCh
}

// TestGroup_ParsesNonTrivialRange verifies that Group returns the
// high-water mark advertised by the server. The knowledge fetcher walks
// backwards from `last`, so a zeroed or mis-parsed value would silently
// read nothing and make every fetch appear empty.
func TestGroup_ParsesNonTrivialRange(t *testing.T) {
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		line, err := readLineFrom(rw)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(line, "GROUP ") {
			return fmt.Errorf("expected GROUP command, got: %q", line)
		}
		if err := sendLine(rw, "211 42 7 100 "+strings.TrimPrefix(line, "GROUP ")); err != nil {
			return err
		}
		_, _ = readLineFrom(rw)
		return sendLine(rw, "205 bye")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	count, first, last, err := c.Group("honeycomb.test.knowledge")
	require.NoError(t, err)
	assert.Equal(t, 42, count)
	assert.Equal(t, 7, first)
	assert.Equal(t, 100, last)

	_ = c.Close()
	<-errCh
}

// TestGroup_MalformedResponse verifies Group surfaces a parse error
// rather than silently returning zero values when the server's 211 line
// is missing numeric fields. Downstream callers would otherwise walk a
// zero-length range and read nothing.
func TestGroup_MalformedResponse(t *testing.T) {
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		if _, err := readLineFrom(rw); err != nil {
			return err
		}
		// Malformed: missing last/name fields.
		if err := sendLine(rw, "211 1 1"); err != nil {
			return err
		}
		_, _ = readLineFrom(rw)
		return sendLine(rw, "205 bye")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	_, _, _, err = c.Group("honeycomb.test.knowledge")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "malformed")

	_ = c.Close()
	<-errCh
}

func TestArticleByID(t *testing.T) {
	const msgID = "<test-123@honeycomb.local>"
	const body = "From: agent@honeycomb.local\r\nSubject: test\r\n\r\nHello world"

	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		// Greeting.
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		// Read ARTICLE command.
		line, err := readLineFrom(rw)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(line, "ARTICLE ") {
			return fmt.Errorf("expected ARTICLE command, got: %q", line)
		}
		// Send 220 + body + dot terminator.
		if err := sendLine(rw, "220 0 "+msgID+" article"); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(rw, "%s\r\n.\r\n", body); err != nil {
			return err
		}
		if err := rw.Flush(); err != nil {
			return err
		}
		// Read QUIT.
		_, _ = readLineFrom(rw)
		return sendLine(rw, "205 bye")
	})
	c, err := NewClient(conn)
	require.NoError(t, err)

	got, err := c.ArticleByID(msgID)
	require.NoError(t, err)
	assert.Contains(t, got, "Hello world")
	assert.Contains(t, got, "From: agent@honeycomb.local")

	_ = c.Close()
	<-errCh
}

func TestPost(t *testing.T) {
	const article = "From: agent@honeycomb.local\r\nSubject: test\r\n\r\nBody text"

	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		// Greeting.
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		// Read POST command.
		line, err := readLineFrom(rw)
		if err != nil {
			return err
		}
		if line != "POST" {
			return fmt.Errorf("expected POST, got: %q", line)
		}
		// Send 340 send-article.
		if err := sendLine(rw, "340 send article"); err != nil {
			return err
		}
		// Read until dot terminator, collecting article lines.
		var received strings.Builder
		for {
			l, err := readLineFrom(rw)
			if err != nil {
				return err
			}
			if l == "." {
				break
			}
			received.WriteString(l)
			received.WriteString("\r\n")
		}
		// Respond 240.
		if err := sendLine(rw, "240 article posted"); err != nil {
			return err
		}
		// Read QUIT.
		_, _ = readLineFrom(rw)
		return sendLine(rw, "205 bye")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	err = c.Post(article)
	assert.NoError(t, err)

	_ = c.Close()
	<-errCh
}

func TestXHDR(t *testing.T) {
	// Happy path: server returns "221 headers follow" and a multi-line
	// body with three entries, then dot-terminator. Client should parse
	// article numbers + values in order, preserving the exact text after
	// the leading whitespace (including multi-word values).
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		line, err := readLineFrom(rw)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(line, "XHDR ") {
			return fmt.Errorf("expected XHDR command, got: %q", line)
		}
		if err := sendLine(rw, "221 X-Honeycomb-Run headers follow"); err != nil {
			return err
		}
		body := "10 run-abc\r\n11 run-abc\r\n12 run-xyz tail\r\n.\r\n"
		if _, err := rw.WriteString(body); err != nil {
			return err
		}
		if err := rw.Flush(); err != nil {
			return err
		}
		_, _ = readLineFrom(rw) // QUIT
		return sendLine(rw, "205 bye")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	entries, err := c.XHDR("X-Honeycomb-Run", "1-")
	require.NoError(t, err)
	require.Len(t, entries, 3)
	assert.Equal(t, 10, entries[0].ArticleNum)
	assert.Equal(t, "run-abc", entries[0].Value)
	assert.Equal(t, 11, entries[1].ArticleNum)
	assert.Equal(t, 12, entries[2].ArticleNum)
	// Multi-word values are preserved verbatim (trimmed of leading
	// whitespace only — the value itself may contain spaces).
	assert.Equal(t, "run-xyz tail", entries[2].Value)

	_ = c.Close()
	<-errCh
}

func TestXHDR_SkipsMalformedLines(t *testing.T) {
	// leafnode occasionally emits blank lines when a header is absent
	// from an article. Ensure the parser skips them rather than failing
	// the whole fetch, and also tolerates lines whose leading token is
	// not a valid article number (e.g. the message-id variant which we
	// don't use but shouldn't crash on).
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		_, _ = readLineFrom(rw) // XHDR
		if err := sendLine(rw, "221 headers follow"); err != nil {
			return err
		}
		// Line 1: valid. Line 2: blank (missing header). Line 3: valid.
		// Line 4: non-numeric leading token.
		body := "1 alpha\r\n\r\n2 beta\r\n<msgid@x> gamma\r\n.\r\n"
		if _, err := rw.WriteString(body); err != nil {
			return err
		}
		return rw.Flush()
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	entries, err := c.XHDR("X-Honeycomb-Run", "1-")
	require.NoError(t, err)
	require.Len(t, entries, 2)
	assert.Equal(t, 1, entries[0].ArticleNum)
	assert.Equal(t, "alpha", entries[0].Value)
	assert.Equal(t, 2, entries[1].ArticleNum)
	assert.Equal(t, "beta", entries[1].Value)

	_ = c.Close()
	<-errCh
}

func TestXHDR_ErrorStatus(t *testing.T) {
	// Non-221 status (e.g. 412 "no group selected") must be surfaced as
	// an error so callers can report it instead of seeing an empty
	// slice that looks like "no matching articles".
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		_, _ = readLineFrom(rw) // XHDR
		return sendLine(rw, "412 no newsgroup selected")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	entries, err := c.XHDR("X-Honeycomb-Run", "1-")
	assert.Nil(t, entries)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unexpected response")

	_ = c.Close()
	<-errCh
}

func TestPost_DotStuffing(t *testing.T) {
	// Article body contains a line starting with "." — must be sent as ".." on the wire.
	const article = "From: agent@honeycomb.local\r\nSubject: test\r\n\r\n.dotline\r\nnormal line"

	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		// Greeting.
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		// Read POST command.
		_, err := readLineFrom(rw)
		if err != nil {
			return err
		}
		// Send 340.
		if err := sendLine(rw, "340 send article"); err != nil {
			return err
		}
		// Read all lines until "." terminator, capturing the raw wire content.
		var wire strings.Builder
		for {
			l, err := readLineFrom(rw)
			if err != nil {
				return err
			}
			if l == "." {
				break
			}
			wire.WriteString(l)
			wire.WriteString("\n")
		}
		// The dot-stuffed line "..dotline" must appear on the wire.
		if !strings.Contains(wire.String(), "..dotline") {
			return fmt.Errorf("dot stuffing missing: wire was:\n%s", wire.String())
		}
		// Respond 240.
		return sendLine(rw, "240 article posted")
		// No QUIT exchange needed — c.Close() will close the pipe.
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	err = c.Post(article)
	assert.NoError(t, err)

	serverErr := <-errCh
	assert.NoError(t, serverErr, "server-side dot stuffing check failed")

	_ = c.Close()
}

// TestArticleByNumber_NoSuchArticleSentinel pins the contract callers
// rely on to distinguish a confirmed gap in the spool from a transport
// failure: when the server returns 423, the resulting error MUST wrap
// ErrNoSuchArticle so errors.Is detects it. The control poller uses
// this exact check to decide whether it's safe to advance the
// high-water mark — if the wire confirms the article doesn't exist,
// advance; otherwise treat as transient and retry.
func TestArticleByNumber_NoSuchArticleSentinel(t *testing.T) {
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		_, _ = readLineFrom(rw) // ARTICLE 42
		return sendLine(rw, "423 no such article in group")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	_, err = c.ArticleByNumber(42)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrNoSuchArticle,
		"a 423 response must wrap ErrNoSuchArticle so callers can errors.Is past confirmed gaps")
	assert.Contains(t, err.Error(), "423",
		"the wire status must remain visible for diagnostics")

	_ = c.Close()
	<-errCh
}

// TestArticleByID_NoSuchArticleSentinel mirrors the byNumber test for
// the Message-ID form — 430 is the corresponding "not found" code.
// The sentinel is shared so callers don't need to know which form
// produced the miss.
func TestArticleByID_NoSuchArticleSentinel(t *testing.T) {
	conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
		if err := sendLine(rw, "200 ready"); err != nil {
			return err
		}
		_, _ = readLineFrom(rw) // ARTICLE <missing@x>
		return sendLine(rw, "430 no such article")
	})

	c, err := NewClient(conn)
	require.NoError(t, err)

	_, err = c.ArticleByID("<missing@x>")
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrNoSuchArticle,
		"a 430 response must wrap ErrNoSuchArticle")

	_ = c.Close()
	<-errCh
}

// TestArticleByNumber_TransportFailureNotSentinel guards the OTHER
// half of the contract: a non-gap failure (transport error, garbled
// status, server 5xx) MUST NOT wrap ErrNoSuchArticle. If it did, the
// control poller would treat it as a confirmed gap and advance past a
// real RUN_REQUEST that's still inbound — silently dropping the work.
//
// We exercise three distinct failure shapes (server 5xx, 412 "no
// newsgroup", and a hard read failure mid-status) so the assertion
// generalises beyond a single response code.
func TestArticleByNumber_TransportFailureNotSentinel(t *testing.T) {
	cases := []struct {
		name    string
		respond func(rw *bufio.ReadWriter) error
	}{
		{
			name: "server_5xx_internal",
			respond: func(rw *bufio.ReadWriter) error {
				return sendLine(rw, "503 internal error")
			},
		},
		{
			name: "no_group_selected_412",
			respond: func(rw *bufio.ReadWriter) error {
				return sendLine(rw, "412 no newsgroup selected")
			},
		},
		{
			name: "server_drops_connection",
			// Closing the pipe without writing a status forces the
			// reader's ReadString to return EOF — modelling a TCP
			// reset or half-open socket.
			respond: nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn, errCh := serveOnce(t, func(rw *bufio.ReadWriter) error {
				if err := sendLine(rw, "200 ready"); err != nil {
					return err
				}
				_, _ = readLineFrom(rw) // ARTICLE 7
				if tc.respond != nil {
					return tc.respond(rw)
				}
				return nil // server hangs up
			})

			c, err := NewClient(conn)
			require.NoError(t, err)

			_, err = c.ArticleByNumber(7)
			require.Error(t, err)
			assert.False(t, errors.Is(err, ErrNoSuchArticle),
				"transport / non-gap failure must NOT wrap ErrNoSuchArticle (got %v)", err)

			_ = c.Close()
			<-errCh
		})
	}
}
