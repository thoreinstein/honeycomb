package irc

import (
	"bufio"
	"fmt"
	"net"
	"strings"
)

// Client is a minimal IRC client for sending PRIVMSG signals.
type Client struct {
	conn   net.Conn
	writer *bufio.Writer
}

// Dial connects to an IRC server and sends NICK/USER registration.
func Dial(addr, nick string) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("irc dial %s: %w", addr, err)
	}
	return NewClient(conn, nick)
}

// NewClient wraps an existing connection as an IRC client.
// Sends NICK and USER registration immediately.
func NewClient(conn net.Conn, nick string) (*Client, error) {
	c := &Client{
		conn:   conn,
		writer: bufio.NewWriter(conn),
	}
	if err := c.send("NICK %s", nick); err != nil {
		conn.Close() //nolint:errcheck
		return nil, fmt.Errorf("irc NICK: %w", err)
	}
	if err := c.send("USER %s 0 * :%s", nick, nick); err != nil {
		conn.Close() //nolint:errcheck
		return nil, fmt.Errorf("irc USER: %w", err)
	}
	return c, nil
}

// sanitize strips CR and LF to prevent IRC protocol injection.
func sanitize(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return s
}

// send writes a formatted IRC command with CRLF termination.
// All arguments are sanitized to prevent protocol injection.
func (c *Client) send(format string, args ...any) error {
	line := sanitize(fmt.Sprintf(format, args...))
	if _, err := c.writer.WriteString(line + "\r\n"); err != nil {
		return err
	}
	return c.writer.Flush()
}

// Privmsg sends a PRIVMSG to a channel or user.
func (c *Client) Privmsg(target, message string) error {
	return c.send("PRIVMSG %s :%s", target, message)
}

// Close sends QUIT and closes the connection.
func (c *Client) Close() error {
	c.send("QUIT") //nolint:errcheck
	return c.conn.Close()
}
