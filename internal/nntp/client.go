package nntp

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// Client is a minimal NNTP client for reading and posting articles.
type Client struct {
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer
}

// Dial connects to an NNTP server and reads the greeting. Uses a background
// context with no deadline — callers that need a timeout should use
// DialContext with context.WithTimeout instead.
func Dial(addr string) (*Client, error) {
	return DialContext(context.Background(), addr)
}

// DialContext connects to an NNTP server using the given context, which can
// carry a deadline or cancellation signal. When the context is cancelled,
// the underlying net.Dialer aborts the in-flight TCP handshake so no
// goroutine is left waiting for a wedged server.
func DialContext(ctx context.Context, addr string) (*Client, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("nntp dial %s: %w", addr, err)
	}
	c, err := NewClient(conn)
	if err != nil {
		conn.Close() //nolint:errcheck
		return nil, err
	}
	return c, nil
}

// NewClient wraps an existing connection (useful for testing with net.Pipe).
// Reads and validates the server greeting — must start with "200" or "201".
func NewClient(conn net.Conn) (*Client, error) {
	c := &Client{
		conn:   conn,
		reader: bufio.NewReader(conn),
		writer: bufio.NewWriter(conn),
	}
	greeting, err := c.readLine()
	if err != nil {
		return nil, fmt.Errorf("nntp greeting: %w", err)
	}
	if !strings.HasPrefix(greeting, "200") && !strings.HasPrefix(greeting, "201") {
		return nil, fmt.Errorf("nntp: unexpected greeting: %q", greeting)
	}
	return c, nil
}

// Group selects a newsgroup and returns the article range metadata
// advertised by the server. The server response must start with "211"
// and follow the RFC 3977 form "211 <count> <first> <last> <name>".
// Missing or malformed numeric fields are reported as an error rather
// than silently zeroed so callers (e.g. the knowledge fetcher) can trust
// the returned high-water mark when they walk backwards from `last`.
func (c *Client) Group(name string) (count, first, last int, err error) {
	resp, err := c.command("GROUP %s", name)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("nntp GROUP %s: %w", name, err)
	}
	if !strings.HasPrefix(resp, "211") {
		return 0, 0, 0, fmt.Errorf("nntp GROUP %s: unexpected response: %q", name, resp)
	}
	// Fields: "211 <count> <first> <last> <name>" (RFC 3977 §6.1.1). We
	// need count/first/last (fields [1]/[2]/[3]); the trailing <name> is
	// the group we just selected, so we ignore it. Some servers emit
	// further trailing text after <name>; strings.Fields tolerates that.
	// Accepting len == 4 (status + three numbers, no name) is lenient
	// against servers that omit the name — pragmatic rather than strict.
	fields := strings.Fields(resp)
	if len(fields) < 4 {
		return 0, 0, 0, fmt.Errorf("nntp GROUP %s: malformed response: %q", name, resp)
	}
	count, err = strconv.Atoi(fields[1])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("nntp GROUP %s: parse count: %w", name, err)
	}
	first, err = strconv.Atoi(fields[2])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("nntp GROUP %s: parse first: %w", name, err)
	}
	last, err = strconv.Atoi(fields[3])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("nntp GROUP %s: parse last: %w", name, err)
	}
	return count, first, last, nil
}

// ArticleByID retrieves an article by Message-ID.
// Returns raw article text (headers + blank line + body).
// The server response must start with "220"; the body is dot-terminated.
func (c *Client) ArticleByID(msgID string) (string, error) {
	resp, err := c.command("ARTICLE %s", msgID)
	if err != nil {
		return "", fmt.Errorf("nntp ARTICLE %s: %w", msgID, err)
	}
	if !strings.HasPrefix(resp, "220") {
		return "", fmt.Errorf("nntp ARTICLE %s: unexpected response: %q", msgID, resp)
	}
	body, err := c.readBody()
	if err != nil {
		return "", fmt.Errorf("nntp ARTICLE %s body: %w", msgID, err)
	}
	return body, nil
}

// ArticleByNumber retrieves an article by its group-local article
// number. The caller must have issued GROUP first to select the
// current group; article numbers are only meaningful within that
// context. Returns raw article text (headers + blank line + body).
// The server response must start with "220"; the body is dot-terminated.
//
// Added to support walking a range of recent articles (e.g. the
// knowledge fetcher's reverse-chronological scan) without the extra
// round trip of resolving each article number back to a Message-ID.
func (c *Client) ArticleByNumber(num int) (string, error) {
	resp, err := c.command("ARTICLE %d", num)
	if err != nil {
		return "", fmt.Errorf("nntp ARTICLE %d: %w", num, err)
	}
	if !strings.HasPrefix(resp, "220") {
		return "", fmt.Errorf("nntp ARTICLE %d: unexpected response: %q", num, resp)
	}
	body, err := c.readBody()
	if err != nil {
		return "", fmt.Errorf("nntp ARTICLE %d body: %w", num, err)
	}
	return body, nil
}

// XHDREntry is a single article-number + header-value pair returned by
// XHDR. The server's response format is "<article-number> <value>" per
// line, dot-terminated. Entries with no value for the requested header
// are omitted server-side on most implementations; any that slip through
// with the RFC 2980 "(none)" sentinel are rendered with Value == "(none)"
// — callers that want to distinguish "missing" from literal "(none)"
// should compare explicitly.
type XHDREntry struct {
	ArticleNum int
	Value      string
}

// XHDR issues an XHDR command (RFC 2980 §9.5) to fetch a single header
// from every article in a range of the currently-selected group. Callers
// must have issued GROUP first; XHDR without a selected group is
// server-dependent and rejected by leafnode.
//
// header is the header name (e.g. "X-Honeycomb-Run"). rangeSpec follows
// RFC 977/2980 range syntax — "1-" for every article in the group,
// "10-20" for a closed range, or a single article number. The result is
// ordered by article number ascending, matching the server's multi-line
// response order.
//
// A "221" status line (headers follow) triggers a dot-terminated body
// read. Any other status is returned as an error with the raw response
// so test and diagnostics can see what went wrong without re-running.
func (c *Client) XHDR(header, rangeSpec string) ([]XHDREntry, error) {
	resp, err := c.command("XHDR %s %s", header, rangeSpec)
	if err != nil {
		return nil, fmt.Errorf("nntp XHDR %s %s: %w", header, rangeSpec, err)
	}
	if !strings.HasPrefix(resp, "221") {
		return nil, fmt.Errorf("nntp XHDR %s %s: unexpected response: %q", header, rangeSpec, resp)
	}
	// The body is dot-terminated; each line is "<article-num> <value>".
	// Folded header continuation lines (leading whitespace, no article
	// number) are skipped — Honeycomb headers are Message-ID-shaped and
	// don't fold in practice, so dropping continuation text is safer
	// than stitching it onto the previous entry when no caller needs it.
	// Revisit if a future header actually folds.
	var entries []XHDREntry
	for {
		line, err := c.readLine()
		if err != nil {
			return nil, fmt.Errorf("nntp XHDR %s %s body: %w", header, rangeSpec, err)
		}
		if line == "." {
			break
		}
		// Undo dot-stuffing.
		if strings.HasPrefix(line, "..") {
			line = line[1:]
		}
		// Split on the first run of whitespace: "123 value text".
		space := strings.IndexAny(line, " \t")
		if space <= 0 {
			// Malformed line (no article number or no value) — skip
			// rather than failing the whole fetch. Servers occasionally
			// emit blank lines when a header is absent; treating the
			// response as all-or-nothing would make one missing value
			// poison the entire discovery pass.
			continue
		}
		numStr := line[:space]
		value := strings.TrimLeft(line[space:], " \t")
		num, convErr := strconv.Atoi(numStr)
		if convErr != nil {
			// Message-ID form of XHDR (single article) returns the
			// message-id in place of the article number; we don't use
			// that form today, but skip rather than fail if it appears.
			continue
		}
		entries = append(entries, XHDREntry{ArticleNum: num, Value: value})
	}
	return entries, nil
}

// Post sends a formatted article to the server.
// Sends POST (expects "340"), transmits the article with dot-stuffing,
// sends the "." terminator, and expects a "240" confirmation.
func (c *Client) Post(article string) error {
	resp, err := c.command("POST")
	if err != nil {
		return fmt.Errorf("nntp POST: %w", err)
	}
	if !strings.HasPrefix(resp, "340") {
		return fmt.Errorf("nntp POST: unexpected response: %q", resp)
	}

	// Send article with dot-stuffing: any line beginning with "." gets an extra "." prepended.
	lines := strings.Split(article, "\n")
	for _, line := range lines {
		// Normalize line ending (strip any trailing CR from CRLF source lines).
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, ".") {
			line = "." + line
		}
		if _, err := fmt.Fprintf(c.writer, "%s\r\n", line); err != nil {
			return fmt.Errorf("nntp POST write: %w", err)
		}
	}
	// Dot-terminator.
	if _, err := fmt.Fprint(c.writer, ".\r\n"); err != nil {
		return fmt.Errorf("nntp POST terminator: %w", err)
	}
	if err := c.writer.Flush(); err != nil {
		return fmt.Errorf("nntp POST flush: %w", err)
	}

	confirm, err := c.readLine()
	if err != nil {
		return fmt.Errorf("nntp POST confirm: %w", err)
	}
	if !strings.HasPrefix(confirm, "240") {
		return fmt.Errorf("nntp POST: unexpected confirmation: %q", confirm)
	}
	return nil
}

// SetDeadline applies an absolute deadline to both reads and writes on
// the underlying connection. A zero time clears any previously set
// deadline. Callers that derive the deadline from a context.Context
// should pass ctx.Deadline()'s value so subsequent NNTP reads (GROUP,
// XHDR, ARTICLE, POST) are bounded by the same clock as the dial — a
// wedged server that accepts the TCP handshake but then stalls will
// surface as a read error rather than an indefinite hang.
//
// The method exists specifically because *Client wraps the net.Conn
// behind a bufio.Reader/Writer, so callers can't reach the conn
// themselves without breaking encapsulation.
func (c *Client) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

// Close sends QUIT and closes the connection.
func (c *Client) Close() error {
	// Best-effort QUIT — ignore errors; connection is going away regardless.
	_, _ = fmt.Fprint(c.writer, "QUIT\r\n")
	_ = c.writer.Flush()
	return c.conn.Close()
}

// readLine reads a CRLF-terminated line from the server and strips the CRLF.
func (c *Client) readLine() (string, error) {
	line, err := c.reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

// command sends a formatted command (with CRLF) and reads the response line.
// sanitize strips CR and LF to prevent NNTP command injection.
func sanitize(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return s
}

func (c *Client) command(format string, args ...any) (string, error) {
	cmd := sanitize(fmt.Sprintf(format, args...))
	if _, err := fmt.Fprintf(c.writer, "%s\r\n", cmd); err != nil {
		return "", err
	}
	if err := c.writer.Flush(); err != nil {
		return "", err
	}
	return c.readLine()
}

// readBody reads a dot-terminated multi-line response, undoing dot-stuffing.
// It returns the body as a single string with CRLF line endings preserved.
func (c *Client) readBody() (string, error) {
	var sb strings.Builder
	for {
		line, err := c.readLine()
		if err != nil {
			return "", err
		}
		if line == "." {
			break
		}
		// Undo dot-stuffing: leading ".." on wire → "." in content.
		if strings.HasPrefix(line, "..") {
			line = line[1:]
		}
		sb.WriteString(line)
		sb.WriteString("\r\n")
	}
	// Strip trailing CRLF added after the last content line.
	result := sb.String()
	result = strings.TrimSuffix(result, "\r\n")
	return result, nil
}
