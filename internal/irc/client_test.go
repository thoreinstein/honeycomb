package irc

import (
	"bufio"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnect(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close() //nolint:errcheck

	done := make(chan struct{})
	go func() {
		defer close(done)
		r := bufio.NewReader(server)
		nick, _ := r.ReadString('\n')
		user, _ := r.ReadString('\n')
		assert.Contains(t, nick, "NICK hc-test")
		assert.Contains(t, user, "USER hc-test")
		// Drain QUIT so Close() can complete.
		r.ReadString('\n') //nolint:errcheck
	}()

	c, err := NewClient(client, "hc-test")
	require.NoError(t, err)
	assert.NotNil(t, c)
	c.Close() //nolint:errcheck
	<-done
}

func TestPrivmsg(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close() //nolint:errcheck

	done := make(chan string, 1)
	go func() {
		r := bufio.NewReader(server)
		r.ReadString('\n') //nolint:errcheck // NICK
		r.ReadString('\n') //nolint:errcheck // USER
		msg, _ := r.ReadString('\n')
		done <- msg
		r.ReadString('\n') //nolint:errcheck // QUIT
	}()

	c, err := NewClient(client, "hc-test")
	require.NoError(t, err)
	defer c.Close() //nolint:errcheck

	err = c.Privmsg("#honeycomb", "STAGE_COMPLETE run=run-123")
	require.NoError(t, err)

	received := <-done
	assert.Contains(t, received, "PRIVMSG #honeycomb :STAGE_COMPLETE run=run-123")
}

func TestClose(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close() //nolint:errcheck

	done := make(chan string, 1)
	go func() {
		r := bufio.NewReader(server)
		r.ReadString('\n') //nolint:errcheck // NICK
		r.ReadString('\n') //nolint:errcheck // USER
		quit, _ := r.ReadString('\n')
		done <- quit
	}()

	c, err := NewClient(client, "hc-test")
	require.NoError(t, err)

	c.Close() //nolint:errcheck

	received := <-done
	assert.Contains(t, received, "QUIT")
}
