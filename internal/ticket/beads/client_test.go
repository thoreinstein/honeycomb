package beads

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/theappiary/honeycomb/internal/broker"
)

func TestClient_Fetch(t *testing.T) {
	tests := []struct {
		name     string
		ticketID string
		runner   CommandRunner
		want     broker.TicketContent
		wantErr  bool
	}{
		{
			name:     "success",
			ticketID: "123",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return []byte(`[{"id":"123","title":"Test Ticket","description":"Test Description","acceptance_criteria":"Test AC","context":"some context","labels":["bug","P1"]}]`), nil
			},
			want: broker.TicketContent{
				ID:                 "123",
				Title:              "Test Ticket",
				Description:        "Test Description",
				AcceptanceCriteria: "Test AC",
				Context:            "some context",
				Labels:             []string{"bug", "P1"},
			},
			wantErr: false,
		},
		{
			name:     "not found",
			ticketID: "456",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return []byte(`[]`), nil
			},
			want:    broker.TicketContent{},
			wantErr: true,
		},
		{
			name:     "cli error",
			ticketID: "789",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return nil, fmt.Errorf("cli failed")
			},
			want:    broker.TicketContent{},
			wantErr: true,
		},
		{
			name:     "invalid json",
			ticketID: "000",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return []byte(`{invalid}`), nil
			},
			want:    broker.TicketContent{},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewClient(tt.runner)
			got, err := c.Fetch(context.Background(), tt.ticketID)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestClient_Create(t *testing.T) {
	t.Run("success minimal", func(t *testing.T) {
		var captured []string
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			captured = append([]string{name}, args...)
			return []byte("bd-123\n"), nil
		}
		c := NewClient(runner)
		id, err := c.Create(context.Background(), CreateRequest{Title: "Follow up"})
		assert.NoError(t, err)
		assert.Equal(t, "bd-123", id)
		assert.Contains(t, captured, "bd")
		assert.Contains(t, captured, "create")
		assert.Contains(t, captured, "--silent")
		assert.Contains(t, captured, "--title")
		assert.Contains(t, captured, "Follow up")
	})

	t.Run("with labels and parent", func(t *testing.T) {
		var captured []string
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			captured = append([]string{name}, args...)
			return []byte("bd-9"), nil
		}
		c := NewClient(runner)
		id, err := c.Create(context.Background(), CreateRequest{
			Title:    "T",
			Body:     "Description here",
			Labels:   []string{"enhancement", "followup"},
			ParentID: "bd-parent",
		})
		assert.NoError(t, err)
		assert.Equal(t, "bd-9", id)
		// Labels joined with comma.
		joined := ""
		for _, a := range captured {
			joined += a + " "
		}
		assert.Contains(t, joined, "--labels enhancement,followup")
		assert.Contains(t, joined, "--deps discovered-from:bd-parent")
		assert.Contains(t, joined, "--description Description here")
	})

	t.Run("empty title rejected", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			t.Fatal("should not invoke runner on empty title")
			return nil, nil
		}
		c := NewClient(runner)
		_, err := c.Create(context.Background(), CreateRequest{Title: "   "})
		assert.Error(t, err)
	})

	t.Run("bd error surfaces", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return nil, fmt.Errorf("bd blew up")
		}
		c := NewClient(runner)
		_, err := c.Create(context.Background(), CreateRequest{Title: "x"})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "bd blew up")
	})

	t.Run("empty output returns error", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return []byte("   \n"), nil
		}
		c := NewClient(runner)
		_, err := c.Create(context.Background(), CreateRequest{Title: "x"})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "empty id")
	})
}

func TestClient_Close(t *testing.T) {
	t.Run("success invokes bd close with id", func(t *testing.T) {
		var captured []string
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			captured = append([]string{name}, args...)
			return []byte(""), nil
		}
		c := NewClient(runner)
		err := c.Close(context.Background(), "bd-7")
		assert.NoError(t, err)
		assert.Equal(t, []string{"bd", "close", "--", "bd-7"}, captured)
	})

	t.Run("already-closed error treated as success", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return nil, fmt.Errorf("exit status 1: ticket already closed")
		}
		c := NewClient(runner)
		assert.NoError(t, c.Close(context.Background(), "bd-7"))
	})

	t.Run("other errors surface", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return nil, fmt.Errorf("bd blew up")
		}
		c := NewClient(runner)
		err := c.Close(context.Background(), "bd-7")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "bd blew up")
	})

	t.Run("empty id rejected", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			t.Fatal("should not invoke runner on empty id")
			return nil, nil
		}
		c := NewClient(runner)
		err := c.Close(context.Background(), "   ")
		assert.Error(t, err)
	})

	// Pin the Copilot nit on isAlreadyClosedErr's scope: a loose
	// `strings.Contains(..., "already")` swallows unrelated errors
	// whose text happens to mention "already" — e.g. a context-
	// cancelled stderr tail or a wiring bug. The guard must only
	// treat command-execution errors as benign, and only for the
	// specific "already closed" / "already done" phrases bd emits.
	t.Run("non-exec error containing 'already' surfaces", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			// No "exit status" marker; not an *exec.ExitError. The
			// close path must treat this as a real failure even
			// though the message mentions "already".
			return nil, fmt.Errorf("context deadline exceeded; bd already drained")
		}
		c := NewClient(runner)
		err := c.Close(context.Background(), "bd-7")
		assert.Error(t, err,
			"non-exec errors must not be swallowed merely because they mention 'already'")
	})

	t.Run("exec error with unrelated 'already' phrase surfaces", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return nil, fmt.Errorf("exit status 2: dependency already removed")
		}
		c := NewClient(runner)
		err := c.Close(context.Background(), "bd-7")
		assert.Error(t, err,
			"exec errors not matching the specific 'already closed'/'already done' phrases must surface")
	})

	t.Run("already-done variant also treated as success", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return nil, fmt.Errorf("exit status 1: ticket already done")
		}
		c := NewClient(runner)
		assert.NoError(t, c.Close(context.Background(), "bd-7"))
	})
}
