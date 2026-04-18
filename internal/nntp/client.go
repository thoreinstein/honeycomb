package nntp

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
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

// Group selects a newsgroup. The server response must start with "211".
func (c *Client) Group(name string) error {
	resp, err := c.command("GROUP %s", name)
	if err != nil {
		return fmt.Errorf("nntp GROUP %s: %w", name, err)
	}
	if !strings.HasPrefix(resp, "211") {
		return fmt.Errorf("nntp GROUP %s: unexpected response: %q", name, resp)
	}
	return nil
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
