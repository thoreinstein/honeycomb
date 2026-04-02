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
	defer server.Close()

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
	c.Close()
	<-done
}

func TestPrivmsg(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()

	done := make(chan string, 1)
	go func() {
		r := bufio.NewReader(server)
		r.ReadString('\n') // NICK
		r.ReadString('\n') // USER
		msg, _ := r.ReadString('\n')
		done <- msg
		r.ReadString('\n') // QUIT
	}()

	c, err := NewClient(client, "hc-test")
	require.NoError(t, err)
	defer c.Close()

	err = c.Privmsg("#honeycomb", "STAGE_COMPLETE run=run-123")
	require.NoError(t, err)

	received := <-done
	assert.Contains(t, received, "PRIVMSG #honeycomb :STAGE_COMPLETE run=run-123")
}

func TestClose(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()

	done := make(chan string, 1)
	go func() {
		r := bufio.NewReader(server)
		r.ReadString('\n') // NICK
		r.ReadString('\n') // USER
		quit, _ := r.ReadString('\n')
		done <- quit
	}()

	c, err := NewClient(client, "hc-test")
	require.NoError(t, err)

	c.Close()

	received := <-done
	assert.Contains(t, received, "QUIT")
}
