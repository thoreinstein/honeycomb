package github

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubRunner returns a CommandRunner that returns the given output.
func stubRunner(output string) CommandRunner {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return []byte(output), nil
	}
}

// errorRunner returns a CommandRunner that always fails.
func errorRunner(msg string) CommandRunner {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return nil, fmt.Errorf("%s", msg)
	}
}

// captureRunner records the command and args, then returns output.
func captureRunner(output string) (CommandRunner, *[][]string) {
	var calls [][]string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		call := append([]string{name}, args...)
		calls = append(calls, call)
		return []byte(output), nil
	}
	return runner, &calls
}

func TestList(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		status  Status
		want    []Issue
		wantErr string
	}{
		{
			name:   "two open issues",
			status: StatusOpen,
			output: `[{"number":1,"title":"Fix bug","body":"Desc one","state":"OPEN","assignees":[{"login":"alice"}]},{"number":2,"title":"Add feat","body":"Desc two","state":"OPEN","assignees":[]}]`,
			want: []Issue{
				{ID: "1", Status: StatusOpen, Title: "Fix bug", Description: "Desc one", Assignee: "alice"},
				{ID: "2", Status: StatusOpen, Title: "Add feat", Description: "Desc two", Assignee: ""},
			},
		},
		{
			name:   "open list excludes in-progress issues",
			status: StatusOpen,
			output: `[{"number":1,"title":"Plain open","body":"","state":"OPEN","assignees":[]},{"number":2,"title":"WIP","body":"","state":"OPEN","assignees":[],"labels":[{"name":"in-progress"}]}]`,
			want: []Issue{
				{ID: "1", Status: StatusOpen, Title: "Plain open", Description: "", Assignee: ""},
			},
		},
		{
			name:   "in-progress list returns labeled issues",
			status: StatusInProgress,
			output: `[{"number":3,"title":"WIP","body":"","state":"OPEN","assignees":[],"labels":[{"name":"in-progress"}]}]`,
			want: []Issue{
				{ID: "3", Status: StatusInProgress, Title: "WIP", Description: "", Assignee: ""},
			},
		},
		{
			name:   "empty list",
			status: StatusOpen,
			output: `[]`,
			want:   []Issue{},
		},
		{
			name:    "malformed JSON",
			status:  StatusOpen,
			output:  `not json`,
			wantErr: "parse issues",
		},
		{
			name:    "gh CLI error",
			status:  StatusOpen,
			wantErr: "gh failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var c *Client
			if tt.wantErr == "gh failed" {
				c = NewClient("owner/repo", WithRunner(errorRunner("gh failed")))
			} else {
				c = NewClient("owner/repo", WithRunner(stubRunner(tt.output)))
			}

			got, err := c.List(t.Context(), tt.status)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestList_PassesCorrectArgs(t *testing.T) {
	t.Run("open", func(t *testing.T) {
		runner, calls := captureRunner("[]")
		c := NewClient("theappiary/honeycomb", WithRunner(runner))

		_, err := c.List(t.Context(), StatusOpen)
		require.NoError(t, err)

		require.Len(t, *calls, 1)
		assert.Equal(t, []string{"gh", "issue", "list", "--repo", "theappiary/honeycomb", "--state", "open", "--json", "number,title,body,state,assignees,labels", "--limit", "100"}, (*calls)[0])
	})

	t.Run("in_progress adds label filter", func(t *testing.T) {
		runner, calls := captureRunner("[]")
		c := NewClient("theappiary/honeycomb", WithRunner(runner))

		_, err := c.List(t.Context(), StatusInProgress)
		require.NoError(t, err)

		require.Len(t, *calls, 1)
		assert.Equal(t, []string{"gh", "issue", "list", "--repo", "theappiary/honeycomb", "--state", "open", "--json", "number,title,body,state,assignees,labels", "--limit", "100", "--label", "in-progress"}, (*calls)[0])
	})
}

func TestGet(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		number  string
		want    Issue
		wantErr string
	}{
		{
			name:   "existing issue",
			number: "42",
			output: `{"number":42,"title":"Fix bug","body":"Details here","state":"OPEN","assignees":[{"login":"bob"}]}`,
			want:   Issue{ID: "42", Status: StatusOpen, Title: "Fix bug", Description: "Details here", Assignee: "bob"},
		},
		{
			name:   "in-progress issue",
			number: "15",
			output: `{"number":15,"title":"WIP feat","body":"Working","state":"OPEN","assignees":[],"labels":[{"name":"in-progress"}]}`,
			want:   Issue{ID: "15", Status: StatusInProgress, Title: "WIP feat", Description: "Working", Assignee: ""},
		},
		{
			name:   "closed issue no assignee",
			number: "7",
			output: `{"number":7,"title":"Old bug","body":"","state":"CLOSED","assignees":[]}`,
			want:   Issue{ID: "7", Status: StatusClosed, Title: "Old bug", Description: "", Assignee: ""},
		},
		{
			name:    "not found",
			number:  "999",
			wantErr: "gh failed",
		},
		{
			name:    "malformed JSON",
			number:  "1",
			output:  `{broken`,
			wantErr: "parse issue",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var c *Client
			if tt.wantErr == "gh failed" {
				c = NewClient("owner/repo", WithRunner(errorRunner("gh failed")))
			} else {
				c = NewClient("owner/repo", WithRunner(stubRunner(tt.output)))
			}

			got, err := c.Get(t.Context(), tt.number)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestGet_PassesCorrectArgs(t *testing.T) {
	runner, calls := captureRunner(`{"number":1,"title":"T","body":"","state":"OPEN","assignees":[]}`)
	c := NewClient("theappiary/honeycomb", WithRunner(runner))

	_, err := c.Get(t.Context(), "42")
	require.NoError(t, err)

	require.Len(t, *calls, 1)
	assert.Equal(t, []string{"gh", "issue", "view", "42", "--repo", "theappiary/honeycomb", "--json", "number,title,body,state,assignees,labels"}, (*calls)[0])
}

func TestAssign(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		runner, calls := captureRunner("")
		c := NewClient("owner/repo", WithRunner(runner))

		err := c.Assign(t.Context(), "5", "alice")
		require.NoError(t, err)

		require.Len(t, *calls, 1)
		assert.Equal(t, []string{"gh", "issue", "edit", "5", "--repo", "owner/repo", "--add-assignee", "alice"}, (*calls)[0])
	})

	t.Run("gh error", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(errorRunner("permission denied")))
		err := c.Assign(t.Context(), "5", "alice")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "permission denied")
	})
}

func TestSetStatus(t *testing.T) {
	t.Run("close", func(t *testing.T) {
		runner, calls := captureRunner("")
		c := NewClient("owner/repo", WithRunner(runner))

		err := c.SetStatus(t.Context(), "10", StatusClosed)
		require.NoError(t, err)

		require.Len(t, *calls, 1)
		assert.Equal(t, []string{"gh", "issue", "close", "10", "--repo", "owner/repo"}, (*calls)[0])
	})

	t.Run("reopen clears in-progress label", func(t *testing.T) {
		runner, calls := captureRunner("")
		c := NewClient("owner/repo", WithRunner(runner))

		err := c.SetStatus(t.Context(), "10", StatusOpen)
		require.NoError(t, err)

		require.Len(t, *calls, 2)
		assert.Equal(t, []string{"gh", "issue", "reopen", "10", "--repo", "owner/repo"}, (*calls)[0])
		assert.Equal(t, []string{"gh", "issue", "edit", "10", "--repo", "owner/repo", "--remove-label", "in-progress"}, (*calls)[1])
	})

	t.Run("in progress reopens then labels", func(t *testing.T) {
		runner, calls := captureRunner("")
		c := NewClient("owner/repo", WithRunner(runner))

		err := c.SetStatus(t.Context(), "10", StatusInProgress)
		require.NoError(t, err)

		require.Len(t, *calls, 2)
		assert.Equal(t, []string{"gh", "issue", "reopen", "10", "--repo", "owner/repo"}, (*calls)[0])
		assert.Equal(t, []string{"gh", "issue", "edit", "10", "--repo", "owner/repo", "--add-label", "in-progress"}, (*calls)[1])
	})
}

func TestSetStatus_Error(t *testing.T) {
	c := NewClient("owner/repo", WithRunner(errorRunner("not found")))
	err := c.SetStatus(t.Context(), "10", StatusClosed)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}
