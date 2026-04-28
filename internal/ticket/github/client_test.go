package github

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubRunner returns a CommandRunner that returns the given output.
// For `gh api repos/.../pulls/NUM/comments` (the inline review
// comments call made from ViewPR) the stub returns an empty
// slurped-pagination response (`[]`, i.e. zero pages) so PR-view
// tests don't have to co-mock both calls; tests that need inline
// review comments should use prViewRunner instead. Other
// `gh api ...` calls (e.g. rate_limit) pass through to the generic
// output so unrelated tests aren't short-circuited.
func stubRunner(output string) CommandRunner {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if isReviewCommentsAPICall(args) {
			return []byte("[]"), nil
		}
		return []byte(output), nil
	}
}

// isReviewCommentsAPICall reports whether the arg slice is a
// `gh api repos/.../pulls/NUM/comments` invocation — the exact shape
// listReviewComments emits. Matching on this exact shape (rather than
// `args[0] == "api"`) keeps the stub from accidentally covering
// rate-limit or issues-comments calls that other tests exercise.
func isReviewCommentsAPICall(args []string) bool {
	if len(args) < 2 || args[0] != "api" {
		return false
	}
	// args[1] is the REST path, e.g. "repos/owner/repo/pulls/42/comments"
	return strings.Contains(args[1], "/pulls/") && strings.HasSuffix(args[1], "/comments")
}

// prViewRunner returns a CommandRunner that dispatches between the
// two gh calls ViewPR makes: `gh pr view ...` → prBody, and
// `gh api repos/.../pulls/NUM/comments` → reviewCommentsBody. Tests
// that exercise the combined ViewPR + listReviewComments path use
// this helper to control both responses independently.
func prViewRunner(prBody, reviewCommentsBody string) CommandRunner {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if isReviewCommentsAPICall(args) {
			return []byte(reviewCommentsBody), nil
		}
		return []byte(prBody), nil
	}
}

// errorRunner returns a CommandRunner that always fails.
func errorRunner(msg string) CommandRunner {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return nil, fmt.Errorf("%s", msg)
	}
}

// captureRunner records the command and args, then returns output.
// As with stubRunner, `gh api .../pulls/NUM/comments` calls (inline
// review comments) are short-circuited to "[]" so callers asserting
// on the PR-view argv don't have to invent a second fixture per test.
func captureRunner(output string) (CommandRunner, *[][]string) {
	var calls [][]string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		call := append([]string{name}, args...)
		calls = append(calls, call)
		if isReviewCommentsAPICall(args) {
			return []byte("[]"), nil
		}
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

func TestClose(t *testing.T) {
	t.Run("invokes gh issue close with repo", func(t *testing.T) {
		runner, calls := captureRunner("")
		c := NewClient("owner/repo", WithRunner(runner))

		err := c.Close(t.Context(), "42")
		require.NoError(t, err)

		require.Len(t, *calls, 1)
		assert.Equal(t, []string{"gh", "issue", "close", "42", "--repo", "owner/repo"}, (*calls)[0])
	})

	t.Run("already-closed error treated as success", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(errorRunner("exit status 1: issue has already been closed")))
		err := c.Close(t.Context(), "42")
		assert.NoError(t, err)
	})

	t.Run("other errors surface", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(errorRunner("authentication required")))
		err := c.Close(t.Context(), "42")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "authentication required")
	})

	t.Run("empty id rejected without shelling out", func(t *testing.T) {
		runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
			t.Fatal("should not invoke runner on empty id")
			return nil, nil
		}
		c := NewClient("owner/repo", WithRunner(runner))
		err := c.Close(t.Context(), "  ")
		require.Error(t, err)
	})
}

func TestListPRs(t *testing.T) {
	openPR := `{"number":42,"state":"OPEN","title":"Add feature","body":"Body text","headRefName":"honeycomb/run-abc","author":{"login":"alice"},"url":"https://github.com/owner/repo/pull/42","isDraft":false,"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z","mergedAt":null,"closedAt":null,"comments":[],"reviews":[]}`
	mergedPR := `{"number":43,"state":"MERGED","title":"Merge me","body":"","headRefName":"honeycomb/run-def","author":{"login":"bob"},"url":"https://github.com/owner/repo/pull/43","isDraft":false,"updatedAt":"2026-04-22T11:00:00Z","createdAt":"2026-04-22T09:30:00Z","mergedAt":"2026-04-22T11:00:00Z","closedAt":"2026-04-22T11:00:00Z","comments":[],"reviews":[]}`

	t.Run("parses open and merged PRs", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner("["+openPR+","+mergedPR+"]")))
		prs, err := c.ListPRs(t.Context(), "honeycomb/run-abc")
		require.NoError(t, err)
		require.Len(t, prs, 2)
		assert.Equal(t, 42, prs[0].Number)
		assert.Equal(t, PRStateOpen, prs[0].State)
		assert.False(t, prs[0].Merged)
		assert.Equal(t, "honeycomb/run-abc", prs[0].HeadRefName)
		assert.Equal(t, "alice", prs[0].Author)
		assert.Equal(t, 43, prs[1].Number)
		assert.Equal(t, PRStateMerged, prs[1].State)
		assert.True(t, prs[1].Merged)
		assert.False(t, prs[1].MergedAt.IsZero())
	})

	t.Run("empty list", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner("[]")))
		prs, err := c.ListPRs(t.Context(), "honeycomb/run-xyz")
		require.NoError(t, err)
		assert.Empty(t, prs)
	})

	t.Run("empty branch rejected", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner("[]")))
		_, err := c.ListPRs(t.Context(), "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "branch is required")
	})

	t.Run("whitespace branch rejected", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner("[]")))
		_, err := c.ListPRs(t.Context(), "   ")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "branch is required")
	})

	t.Run("malformed JSON wrapped with context", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner("not json")))
		_, err := c.ListPRs(t.Context(), "honeycomb/run-xyz")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "parse prs")
	})

	t.Run("gh CLI error wrapped with branch context", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(errorRunner("gh exploded")))
		_, err := c.ListPRs(t.Context(), "honeycomb/run-xyz")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "honeycomb/run-xyz")
		assert.Contains(t, err.Error(), "gh exploded")
	})
}

func TestListPRs_PassesCorrectArgs(t *testing.T) {
	runner, calls := captureRunner("[]")
	c := NewClient("theappiary/honeycomb", WithRunner(runner))

	_, err := c.ListPRs(t.Context(), "honeycomb/run-abc")
	require.NoError(t, err)

	require.Len(t, *calls, 1)
	assert.Equal(t, []string{
		"gh", "pr", "list",
		"--repo", "theappiary/honeycomb",
		"--head", "honeycomb/run-abc",
		"--state", "all",
		"--json", prFields,
		"--limit", "100",
	}, (*calls)[0])
}

func TestViewPR(t *testing.T) {
	// IDs are GraphQL node strings ("IC_..." for issue comments,
	// "PRR_..." for reviews) — see hc-4ni.17 for the wire-shape
	// change that motivated the int64→string flip.
	body := `{
		"number": 42,
		"state": "OPEN",
		"title": "Add feature",
		"body": "desc",
		"headRefName": "honeycomb/run-abc",
		"author": {"login": "alice"},
		"url": "https://github.com/owner/repo/pull/42",
		"isDraft": false,
		"updatedAt": "2026-04-22T10:00:00Z",
		"createdAt": "2026-04-22T09:00:00Z",
		"mergedAt": null,
		"closedAt": null,
		"comments": [
			{"id": "IC_kwDO_100", "author": {"login": "bob"}, "body": "nice", "createdAt": "2026-04-22T09:15:00Z"},
			{"id": "IC_kwDO_101", "author": {"login": "carol"}, "body": "fix this", "createdAt": "2026-04-22T09:20:00Z"}
		],
		"reviews": [
			{"id": "PRR_kwDO_200", "author": {"login": "dave"}, "state": "APPROVED", "body": "lgtm", "submittedAt": "2026-04-22T09:30:00Z"},
			{"id": "PRR_kwDO_201", "author": {"login": "erin"}, "state": "CHANGES_REQUESTED", "body": "no", "submittedAt": "2026-04-22T09:45:00Z"}
		]
	}`

	t.Run("populates all fields", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner(body)))
		pr, err := c.ViewPR(t.Context(), 42)
		require.NoError(t, err)
		assert.Equal(t, 42, pr.Number)
		assert.Equal(t, PRStateOpen, pr.State)
		assert.Equal(t, "alice", pr.Author)
		require.Len(t, pr.Comments, 2)
		assert.Equal(t, "IC_kwDO_100", pr.Comments[0].ID)
		assert.Equal(t, "bob", pr.Comments[0].Author)
		require.Len(t, pr.Reviews, 2)
		assert.Equal(t, "PRR_kwDO_200", pr.Reviews[0].ID)
		assert.Equal(t, PRReviewApproved, pr.Reviews[0].State)
		assert.Equal(t, PRReviewChangesRequested, pr.Reviews[1].State)
	})

	t.Run("merged PR populates MergedAt and Merged flag", func(t *testing.T) {
		mergedBody := `{"number":43,"state":"MERGED","title":"m","body":"","headRefName":"h","author":{"login":"a"},"url":"u","isDraft":false,"mergedAt":"2026-04-22T12:00:00Z","closedAt":"2026-04-22T12:00:00Z","updatedAt":"2026-04-22T12:00:00Z","createdAt":"2026-04-22T11:00:00Z","comments":[],"reviews":[]}`
		c := NewClient("owner/repo", WithRunner(stubRunner(mergedBody)))
		pr, err := c.ViewPR(t.Context(), 43)
		require.NoError(t, err)
		assert.Equal(t, PRStateMerged, pr.State)
		assert.True(t, pr.Merged)
		expected := time.Date(2026, 4, 22, 12, 0, 0, 0, time.UTC)
		assert.True(t, pr.MergedAt.Equal(expected), "MergedAt should be parsed RFC3339")
	})

	t.Run("rejects non-positive number", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner(body)))
		_, err := c.ViewPR(t.Context(), 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "positive")
		_, err = c.ViewPR(t.Context(), -1)
		require.Error(t, err)
	})

	t.Run("gh CLI error wrapped with number", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(errorRunner("no pull requests found")))
		_, err := c.ViewPR(t.Context(), 42)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "42")
		assert.Contains(t, err.Error(), "no pull requests found")
	})

	t.Run("malformed JSON", func(t *testing.T) {
		c := NewClient("owner/repo", WithRunner(stubRunner("{broken")))
		_, err := c.ViewPR(t.Context(), 42)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "parse pr")
	})
}

func TestViewPR_PassesCorrectArgs(t *testing.T) {
	runner, calls := captureRunner(`{"number":42,"state":"OPEN","title":"T","body":"","headRefName":"b","author":{"login":"a"},"url":"u","isDraft":false,"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z","mergedAt":null,"closedAt":null,"comments":[],"reviews":[]}`)
	c := NewClient("theappiary/honeycomb", WithRunner(runner))

	_, err := c.ViewPR(t.Context(), 42)
	require.NoError(t, err)

	// ViewPR makes two gh calls per invocation: `gh pr view --json ...`
	// for PR metadata, then `gh api repos/OWNER/REPO/pulls/NUM/comments`
	// for inline review comments. Assert on both to pin the exact argv
	// we hand to gh — a rename of either shape should break the test.
	require.Len(t, *calls, 2)
	assert.Equal(t, []string{
		"gh", "pr", "view", "42",
		"--repo", "theappiary/honeycomb",
		"--json", prFields,
	}, (*calls)[0])
	assert.Equal(t, []string{
		"gh", "api", "repos/theappiary/honeycomb/pulls/42/comments",
		"--paginate", "--slurp",
	}, (*calls)[1])
}

func TestDetectRepo_ParsesOwnerRepo(t *testing.T) {
	runner, calls := captureRunner("theappiary/honeycomb\n")
	got, err := DetectRepo(t.Context(), WithRunner(runner))
	require.NoError(t, err)
	assert.Equal(t, "theappiary/honeycomb", got, "trailing newline should be trimmed")
	require.Len(t, *calls, 1)
	assert.Equal(t, []string{
		"gh", "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner",
	}, (*calls)[0])
}

func TestDetectRepo_EmptyResultRejected(t *testing.T) {
	// An empty nameWithOwner means we're not in a github checkout or
	// gh lost authentication; treat it as an error so the caller can
	// fall back gracefully instead of wiring a blank repo string into
	// the PR poller.
	runner := stubRunner("")
	_, err := DetectRepo(t.Context(), WithRunner(runner))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty")
}

func TestDetectRepo_GHError(t *testing.T) {
	_, err := DetectRepo(t.Context(), WithRunner(errorRunner("no remote configured")))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no remote configured")
}

func TestGetSelf_ParsesLogin(t *testing.T) {
	runner, calls := captureRunner("honeycomb-bot\n")
	got, err := GetSelf(t.Context(), WithRunner(runner))
	require.NoError(t, err)
	assert.Equal(t, "honeycomb-bot", got, "trailing newline should be trimmed")
	require.Len(t, *calls, 1)
	assert.Equal(t, []string{
		"gh", "api", "user", "--jq", ".login",
	}, (*calls)[0])
}

func TestGetSelf_EmptyResultRejected(t *testing.T) {
	// An empty login means gh succeeded but returned no payload —
	// usually a misconfigured token. Treat it as an error so the
	// caller falls back gracefully instead of wiring a blank
	// login string into the self-author gate (which would match
	// every comment whose author is empty).
	runner := stubRunner("")
	_, err := GetSelf(t.Context(), WithRunner(runner))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty")
}

func TestGetSelf_GHError(t *testing.T) {
	_, err := GetSelf(t.Context(), WithRunner(errorRunner("authentication required")))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "authentication required")
}

func TestPRFields_IncludesNewKeys(t *testing.T) {
	// Regression guard: the broker requires the merge commit OID and
	// status-check rollup on every PR fetch — if a refactor drops these
	// keys from the gh query, the corresponding poller events go dark.
	assert.Contains(t, prFields, "mergeCommit",
		"prFields must include `mergeCommit` so pr_merged events can carry the OID")
	assert.Contains(t, prFields, "statusCheckRollup",
		"prFields must include `statusCheckRollup` so pr_status_check events can fire")
}

func TestViewPR_ParsesMergeCommit(t *testing.T) {
	body := `{
		"number":99,
		"state":"MERGED",
		"title":"Squash landed",
		"body":"",
		"headRefName":"feature/x",
		"author":{"login":"alice"},
		"url":"u",
		"isDraft":false,
		"mergedAt":"2026-04-22T12:00:00Z",
		"closedAt":"2026-04-22T12:00:00Z",
		"updatedAt":"2026-04-22T12:00:00Z",
		"createdAt":"2026-04-22T11:00:00Z",
		"mergeCommit":{"oid":"abcdef0123456789"},
		"comments":[],
		"reviews":[],
		"statusCheckRollup":[]
	}`
	c := NewClient("owner/repo", WithRunner(stubRunner(body)))
	pr, err := c.ViewPR(t.Context(), 99)
	require.NoError(t, err)
	assert.Equal(t, "abcdef0123456789", pr.MergeCommitOID,
		"mergeCommit.oid should be parsed onto MergeCommitOID")
	assert.True(t, pr.Merged)
}

func TestViewPR_AbsentMergeCommit_IsEmpty(t *testing.T) {
	// Open PRs have `mergeCommit: null` (or it's omitted entirely).
	// Both shapes must decode to an empty MergeCommitOID without
	// panicking on the nil pointer.
	body := `{
		"number":42,"state":"OPEN","title":"t","body":"","headRefName":"b",
		"author":{"login":"a"},"url":"u","isDraft":false,
		"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z",
		"mergedAt":null,"closedAt":null,
		"mergeCommit":null,
		"comments":[],"reviews":[],"statusCheckRollup":[]
	}`
	c := NewClient("owner/repo", WithRunner(stubRunner(body)))
	pr, err := c.ViewPR(t.Context(), 42)
	require.NoError(t, err)
	assert.Empty(t, pr.MergeCommitOID)
}

func TestViewPR_ParsesStatusCheckRollup(t *testing.T) {
	// gh's statusCheckRollup mixes Checks API entries (with `name`,
	// `status`, `conclusion`, `detailsUrl`, `completedAt`) with legacy
	// commit-status entries (with `context`, `state`, `targetUrl`).
	// Both should normalise into PRStatusCheck via toPRStatusCheck's
	// fallback rules.
	body := `{
		"number":42,"state":"OPEN","title":"t","body":"","headRefName":"b",
		"author":{"login":"a"},"url":"u","isDraft":false,
		"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z",
		"mergedAt":null,"closedAt":null,"comments":[],"reviews":[],
		"statusCheckRollup":[
			{"name":"build","status":"COMPLETED","conclusion":"SUCCESS","detailsUrl":"https://ci/build/1","completedAt":"2026-04-22T09:30:00Z"},
			{"name":"test","status":"IN_PROGRESS","conclusion":"","detailsUrl":"https://ci/test/2"},
			{"context":"legacy/lint","state":"FAILURE","targetUrl":"https://legacy/lint"}
		]
	}`
	c := NewClient("owner/repo", WithRunner(stubRunner(body)))
	pr, err := c.ViewPR(t.Context(), 42)
	require.NoError(t, err)
	require.Len(t, pr.StatusChecks, 3)

	// Checks API entry with terminal conclusion.
	assert.Equal(t, "build", pr.StatusChecks[0].Name)
	assert.Equal(t, "COMPLETED", pr.StatusChecks[0].Status)
	assert.Equal(t, PRCheckSuccess, pr.StatusChecks[0].Conclusion)
	assert.Equal(t, "https://ci/build/1", pr.StatusChecks[0].DetailsURL)
	assert.False(t, pr.StatusChecks[0].CompletedAt.IsZero())

	// Checks API entry still in flight: empty Conclusion is the signal.
	assert.Equal(t, "test", pr.StatusChecks[1].Name)
	assert.Equal(t, PRCheckConclusion(""), pr.StatusChecks[1].Conclusion)

	// Legacy commit-status entry: name, conclusion, and details URL all
	// fall back to the legacy fields.
	assert.Equal(t, "legacy/lint", pr.StatusChecks[2].Name)
	assert.Equal(t, PRCheckFailure, pr.StatusChecks[2].Conclusion)
	assert.Equal(t, "https://legacy/lint", pr.StatusChecks[2].DetailsURL)
}

func TestViewPR_LegacyPendingIsNotTerminal(t *testing.T) {
	// Legacy commit statuses (Travis-style) use `state` with one of
	// {pending, success, failure, error}. The Checks API's equivalent
	// "this check is still running" signal is an empty `conclusion`.
	// toPRStatusCheck must translate legacy PENDING into empty
	// Conclusion, not leak it through as a non-empty (and therefore
	// "terminal") value — otherwise the poller persists the check as
	// completed and the later SUCCESS/FAILURE/ERROR for the same check
	// name is silently deduped and dropped.
	//
	// gh is known to emit legacy state in either upper- or lower-case
	// across versions, so we cover both. We also cover the "status: in
	// progress but Checks API sent empty conclusion" case alongside
	// the legacy PENDING cases to lock the in-flight contract in for
	// every known flavor.
	body := `{
		"number":42,"state":"OPEN","title":"t","body":"","headRefName":"b",
		"author":{"login":"a"},"url":"u","isDraft":false,
		"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z",
		"mergedAt":null,"closedAt":null,"comments":[],"reviews":[],
		"statusCheckRollup":[
			{"context":"legacy/lint","state":"PENDING","targetUrl":"https://legacy/lint"},
			{"context":"legacy/deploy","state":"pending","targetUrl":"https://legacy/deploy"},
			{"name":"test","status":"QUEUED","conclusion":"","detailsUrl":"https://ci/test/2"}
		]
	}`
	c := NewClient("owner/repo", WithRunner(stubRunner(body)))
	pr, err := c.ViewPR(t.Context(), 42)
	require.NoError(t, err)
	require.Len(t, pr.StatusChecks, 3)

	for i, ck := range pr.StatusChecks {
		assert.Equal(t, PRCheckConclusion(""), ck.Conclusion,
			"checks[%d] (%q): legacy PENDING / Checks API empty must not be terminal",
			i, ck.Name)
	}
	// Name / DetailsURL fallbacks still apply for the legacy entries
	// even though the terminal flag is suppressed.
	assert.Equal(t, "legacy/lint", pr.StatusChecks[0].Name)
	assert.Equal(t, "https://legacy/lint", pr.StatusChecks[0].DetailsURL)
	assert.Equal(t, "legacy/deploy", pr.StatusChecks[1].Name)
}

func TestViewPR_MergesInlineReviewComments(t *testing.T) {
	// ViewPR must fetch inline review comments via a second gh call
	// (`gh api .../pulls/NUM/comments`) and graft them onto the same
	// PRSnapshot.Comments slice as the issue-style comments from
	// `gh pr view --json`. Path / Line / InReplyTo are the new metadata
	// the Translator uses to route file-anchored feedback.
	//
	// Issue and inline IDs are GraphQL node-IDs ("IC_..." / "PRRC_...");
	// REST passes them through as `node_id` and `in_reply_to_node_id`.
	prBody := `{
		"number": 42,
		"state": "OPEN",
		"title": "t",
		"body": "",
		"headRefName": "b",
		"author": {"login": "alice"},
		"url": "u",
		"isDraft": false,
		"updatedAt": "2026-04-22T10:00:00Z",
		"createdAt": "2026-04-22T09:00:00Z",
		"mergedAt": null,
		"closedAt": null,
		"comments": [
			{"id": "IC_kwDO_100", "author": {"login": "bob"}, "body": "issue-level", "createdAt": "2026-04-22T09:15:00Z"}
		],
		"reviews": []
	}`
	// Two inline review comments: one top-level (no in_reply_to_node_id)
	// and one reply. Replies are identified by a non-empty
	// in_reply_to_node_id pointing at the parent comment's node_id.
	//
	// `gh api --paginate --slurp` wraps each page in an outer array —
	// one page here means `[[c1, c2]]`, not `[c1, c2]`.
	reviewCommentsBody := `[[
		{
			"id": 500,
			"node_id": "PRRC_kwDO_500",
			"user": {"login": "carol"},
			"body": "line-level nit",
			"path": "internal/foo.go",
			"line": 42,
			"created_at": "2026-04-22T09:20:00Z"
		},
		{
			"id": 501,
			"node_id": "PRRC_kwDO_501",
			"user": {"login": "alice"},
			"body": "reply",
			"path": "internal/foo.go",
			"line": 42,
			"in_reply_to_id": 500,
			"in_reply_to_node_id": "PRRC_kwDO_500",
			"created_at": "2026-04-22T09:25:00Z"
		}
	]]`

	c := NewClient("owner/repo", WithRunner(prViewRunner(prBody, reviewCommentsBody)))
	pr, err := c.ViewPR(t.Context(), 42)
	require.NoError(t, err)

	// Issue comment + two inline comments = 3 total. Issue comments
	// come first (from `gh pr view`), inline comments appended after.
	require.Len(t, pr.Comments, 3)

	// Issue comment has empty Path / Line / InReplyTo.
	assert.Equal(t, "IC_kwDO_100", pr.Comments[0].ID)
	assert.Equal(t, "bob", pr.Comments[0].Author)
	assert.Empty(t, pr.Comments[0].Path, "issue comments should leave Path zero-valued")
	assert.Zero(t, pr.Comments[0].Line)
	assert.Empty(t, pr.Comments[0].InReplyTo)

	// Top-level inline comment: Path + Line populated, InReplyTo empty.
	// RESTID comes from the legacy numeric `id` field GitHub returns
	// alongside `node_id` — we keep both because the documented reply
	// endpoint requires the integer, while the rest of the pipeline
	// dedups on the stable node-ID string.
	assert.Equal(t, "PRRC_kwDO_500", pr.Comments[1].ID)
	assert.Equal(t, int64(500), pr.Comments[1].RESTID,
		"top-level inline comment must carry the numeric REST id for the reply endpoint")
	assert.Equal(t, "carol", pr.Comments[1].Author)
	assert.Equal(t, "internal/foo.go", pr.Comments[1].Path)
	assert.Equal(t, 42, pr.Comments[1].Line)
	assert.Empty(t, pr.Comments[1].InReplyTo, "top-level inline comment has no parent")
	assert.Zero(t, pr.Comments[1].InReplyToRESTID, "top-level comment has no parent REST id")

	// Reply: InReplyTo points at parent node-ID, and InReplyToRESTID at
	// the parent's numeric id — that integer is what the agent passes
	// to the documented `/replies` endpoint as `comment_id`.
	assert.Equal(t, "PRRC_kwDO_501", pr.Comments[2].ID)
	assert.Equal(t, int64(501), pr.Comments[2].RESTID)
	assert.Equal(t, "PRRC_kwDO_500", pr.Comments[2].InReplyTo,
		"reply should carry parent comment node-ID so the Translator can thread them")
	assert.Equal(t, int64(500), pr.Comments[2].InReplyToRESTID,
		"reply must carry the parent's numeric REST id for the replies endpoint")
}

func TestViewPR_HandlesEmptyReviewCommentsBody(t *testing.T) {
	// Some mock setups and older gh versions return a bare newline (or
	// an empty body) when an array endpoint has no entries instead of
	// the canonical "[]". listReviewComments must treat that as "no
	// inline comments" — not as a parse error — so ViewPR stays
	// resilient to minor response shape drift.
	prBody := `{
		"number":1,"state":"OPEN","title":"t","body":"","headRefName":"b",
		"author":{"login":"a"},"url":"u","isDraft":false,
		"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z",
		"mergedAt":null,"closedAt":null,"comments":[],"reviews":[]
	}`
	c := NewClient("owner/repo", WithRunner(prViewRunner(prBody, "\n")))
	pr, err := c.ViewPR(t.Context(), 1)
	require.NoError(t, err)
	assert.Empty(t, pr.Comments, "empty gh api response should yield zero inline comments")
}

func TestViewPR_PropagatesReviewCommentsError(t *testing.T) {
	// A failure from `gh api pulls/.../comments` must surface as an
	// error so the poller's per-run WARN log fires — silently falling
	// back to "no inline comments" would mask real API outages and the
	// broker would never emit inline-comment events for the affected
	// PR.
	prBody := `{
		"number":1,"state":"OPEN","title":"t","body":"","headRefName":"b",
		"author":{"login":"a"},"url":"u","isDraft":false,
		"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z",
		"mergedAt":null,"closedAt":null,"comments":[],"reviews":[]
	}`
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if len(args) > 0 && args[0] == "api" {
			return nil, fmt.Errorf("gh api boom")
		}
		return []byte(prBody), nil
	}
	c := NewClient("owner/repo", WithRunner(runner))
	_, err := c.ViewPR(t.Context(), 1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "gh api boom")
}

// TestViewPR_FlattensMultiPageReviewComments guards against the
// pagination bug that `gh api --paginate` alone would introduce.
// Without `--slurp`, multi-page responses come back as concatenated
// JSON arrays (`[p1...][p2...]`) which is not valid JSON; with
// `--slurp`, each page is wrapped in an outer array so the body is
// `[[p1...], [p2...]]`. This test asserts both that the flag is
// passed AND that the flattened output preserves page order.
func TestViewPR_FlattensMultiPageReviewComments(t *testing.T) {
	prBody := `{
		"number":7,"state":"OPEN","title":"t","body":"","headRefName":"b",
		"author":{"login":"a"},"url":"u","isDraft":false,
		"updatedAt":"2026-04-22T10:00:00Z","createdAt":"2026-04-22T09:00:00Z",
		"mergedAt":null,"closedAt":null,"comments":[],"reviews":[]
	}`
	// Three pages' worth of inline comments slurped into a single
	// outer array. The pagination boundary is invisible once flattened
	// — consumers should just see four PRComments in page order.
	multiPageBody := `[
		[
			{"id": 1, "node_id": "PRRC_kwDO_1", "user": {"login": "u1"}, "body": "p1c1", "path": "a.go", "line": 1, "created_at": "2026-04-22T09:01:00Z"},
			{"id": 2, "node_id": "PRRC_kwDO_2", "user": {"login": "u2"}, "body": "p1c2", "path": "a.go", "line": 2, "created_at": "2026-04-22T09:02:00Z"}
		],
		[
			{"id": 3, "node_id": "PRRC_kwDO_3", "user": {"login": "u3"}, "body": "p2c1", "path": "b.go", "line": 1, "created_at": "2026-04-22T09:03:00Z"}
		],
		[
			{"id": 4, "node_id": "PRRC_kwDO_4", "user": {"login": "u4"}, "body": "p3c1", "path": "c.go", "line": 1, "in_reply_to_id": 1, "in_reply_to_node_id": "PRRC_kwDO_1", "created_at": "2026-04-22T09:04:00Z"}
		]
	]`

	var reviewArgs []string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if isReviewCommentsAPICall(args) {
			reviewArgs = append([]string(nil), args...)
			return []byte(multiPageBody), nil
		}
		return []byte(prBody), nil
	}
	c := NewClient("owner/repo", WithRunner(runner))
	pr, err := c.ViewPR(t.Context(), 7)
	require.NoError(t, err)

	// Must pass --slurp so multi-page responses form a valid JSON
	// array; without it, gh emits concatenated arrays that
	// json.Unmarshal rejects. Also verify --paginate is still there.
	assert.Contains(t, reviewArgs, "--paginate",
		"gh api call must use --paginate to walk every page")
	assert.Contains(t, reviewArgs, "--slurp",
		"gh api call must use --slurp so multi-page output is a single valid JSON array")

	require.Len(t, pr.Comments, 4, "all four inline comments across three pages should be merged")

	// Order should match the page / item order in the slurped response.
	assert.Equal(t, "PRRC_kwDO_1", pr.Comments[0].ID)
	assert.Equal(t, "PRRC_kwDO_2", pr.Comments[1].ID)
	assert.Equal(t, "PRRC_kwDO_3", pr.Comments[2].ID)
	assert.Equal(t, "PRRC_kwDO_4", pr.Comments[3].ID)

	// Spot-check a field from a later page to prove it wasn't
	// silently dropped by the old single-array parser.
	assert.Equal(t, "b.go", pr.Comments[2].Path)
	assert.Equal(t, "PRRC_kwDO_1", pr.Comments[3].InReplyTo,
		"reply metadata must survive flattening across pages")
}

func TestCreatePR(t *testing.T) {
	tests := []struct {
		name       string
		req        CreatePRRequest
		output     string
		wantArgs   []string // substrings that must appear in the captured argv
		absentArgs []string // substrings that must NOT appear
		wantURL    string
		wantNumber int
		wantErr    string
	}{
		{
			name: "happy path with base and no draft",
			req: CreatePRRequest{
				Title: "feat: add auto-PR",
				Body:  "Implements hc-xyz.",
				Head:  "honeycomb/run-abc123",
				Base:  "main",
			},
			output:     "https://github.com/owner/repo/pull/42\n",
			wantArgs:   []string{"pr", "create", "--title", "feat: add auto-PR", "--head", "honeycomb/run-abc123", "--base", "main"},
			absentArgs: []string{"--draft"},
			wantURL:    "https://github.com/owner/repo/pull/42",
			wantNumber: 42,
		},
		{
			name: "draft flag is passed",
			req: CreatePRRequest{
				Title: "draft feature",
				Body:  "wip",
				Head:  "honeycomb/run-draft",
				Draft: true,
			},
			output:     "https://github.com/owner/repo/pull/7\n",
			wantArgs:   []string{"--draft", "--head", "honeycomb/run-draft"},
			absentArgs: []string{"--base"},
			wantURL:    "https://github.com/owner/repo/pull/7",
			wantNumber: 7,
		},
		{
			name: "preamble line before URL is ignored",
			req: CreatePRRequest{
				Title: "x",
				Body:  "",
				Head:  "honeycomb/run-pre",
			},
			output: "Creating pull request for honeycomb/run-pre into main in owner/repo\n\nhttps://github.com/owner/repo/pull/101\n",
			wantArgs: []string{"pr", "create", "--head", "honeycomb/run-pre",
				"--body", ""},
			wantURL:    "https://github.com/owner/repo/pull/101",
			wantNumber: 101,
		},
		{
			name: "empty title rejected before shelling out",
			req: CreatePRRequest{
				Title: "   ",
				Head:  "honeycomb/run-x",
			},
			wantErr: "title is required",
		},
		{
			name: "empty head rejected before shelling out",
			req: CreatePRRequest{
				Title: "valid",
				Head:  "",
			},
			wantErr: "head branch is required",
		},
		{
			name: "gh error is wrapped",
			req: CreatePRRequest{
				Title: "x",
				Head:  "honeycomb/run-err",
			},
			wantErr: "gh failed",
		},
		{
			name: "unparseable output surfaces error",
			req: CreatePRRequest{
				Title: "x",
				Head:  "honeycomb/run-bad",
			},
			output:  "gh is sending you a cookie now\n",
			wantErr: "could not parse PR URL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured []string
			var c *Client
			if tt.wantErr == "gh failed" {
				c = NewClient("owner/repo", WithRunner(errorRunner("gh failed")))
			} else {
				c = NewClient("owner/repo", WithRunner(func(ctx context.Context, name string, args ...string) ([]byte, error) {
					captured = append([]string{name}, args...)
					return []byte(tt.output), nil
				}))
			}

			got, err := c.CreatePR(t.Context(), tt.req)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantURL, got.URL)
			assert.Equal(t, tt.wantNumber, got.Number)

			joined := strings.Join(captured, " ")
			for _, want := range tt.wantArgs {
				assert.Contains(t, joined, want, "expected argv to contain %q, got %q", want, joined)
			}
			for _, absent := range tt.absentArgs {
				assert.NotContains(t, joined, absent, "argv must not contain %q", absent)
			}
			// Sanity: --repo and repo slug must always flow through.
			assert.Contains(t, joined, "--repo owner/repo")
		})
	}
}

// Regression: when gh outputs multiple URLs (e.g. a remote URL followed
// by the PR URL), parseCreatePROutput takes the last /pull/<N> match.
func TestCreatePR_PicksLastPullURL(t *testing.T) {
	const out = "https://github.com/owner/repo\nhttps://github.com/owner/repo/pull/99\n"
	c := NewClient("owner/repo", WithRunner(stubRunner(out)))

	got, err := c.CreatePR(t.Context(), CreatePRRequest{
		Title: "x",
		Head:  "honeycomb/run-multi",
	})
	require.NoError(t, err)
	assert.Equal(t, 99, got.Number)
	assert.Equal(t, "https://github.com/owner/repo/pull/99", got.URL)
}

// Trailing fragment/query on the URL (e.g. gh adds #issuecomment-... in
// some layouts) must not break number parsing.
func TestCreatePR_StripsTrailingFragment(t *testing.T) {
	const out = "https://github.com/owner/repo/pull/123#issuecomment-123\n"
	c := NewClient("owner/repo", WithRunner(stubRunner(out)))

	got, err := c.CreatePR(t.Context(), CreatePRRequest{
		Title: "x",
		Head:  "honeycomb/run-frag",
	})
	require.NoError(t, err)
	assert.Equal(t, 123, got.Number)
}

// AddReply's two code paths — top-level issue comment vs threaded
// inline reply — each shell out to a distinct gh invocation. The
// tests capture the argv so a regression (e.g. wrong endpoint,
// wrong typed-field marker) surfaces immediately.
func TestAddReply_TopLevelIssueComment(t *testing.T) {
	runner, calls := captureRunner("")
	c := NewClient("owner/repo", WithRunner(runner))

	require.NoError(t, c.AddReply(t.Context(), 42, 0, "Looks good"))

	require.Len(t, *calls, 1)
	argv := strings.Join((*calls)[0], " ")
	assert.Contains(t, argv, "gh pr comment 42")
	assert.Contains(t, argv, "--repo owner/repo")
	assert.Contains(t, argv, "--body Looks good")
	assert.NotContains(t, argv, "api", "top-level comments must use `gh pr comment`, not REST")
}

// TestAddReply_InlineThreadedReply pins the documented REST contract
// for inline review-comment replies. Per
// https://docs.github.com/en/rest/pulls/comments?apiVersion=2022-11-28#create-a-reply-for-a-review-comment
// the endpoint is
// `POST /repos/{owner}/{repo}/pulls/{pull_number}/comments/{comment_id}/replies`
// where `comment_id` is the legacy numeric REST id of the review
// comment to reply to — NOT a GraphQL node id like "PRRC_kwDO_777".
// Earlier in this branch we mistakenly POSTed to the bare
// `/pulls/{n}/comments` endpoint with `in_reply_to=<node_id>`, which
// 404s/422s in production; this test now locks in the documented
// shape.
func TestAddReply_InlineThreadedReply(t *testing.T) {
	runner, calls := captureRunner("")
	c := NewClient("owner/repo", WithRunner(runner))

	require.NoError(t, c.AddReply(t.Context(), 42, 777, "Good catch"))

	require.Len(t, *calls, 1)
	argv := strings.Join((*calls)[0], " ")
	// The numeric comment id goes in the URL path, not the payload.
	assert.Contains(t, argv, "gh api repos/owner/repo/pulls/42/comments/777/replies",
		"reply endpoint must be the documented /comments/{comment_id}/replies form with the integer id in the URL")
	assert.Contains(t, argv, "-X POST")
	assert.Contains(t, argv, "body=Good catch")
	// Regression guards: the legacy / mistaken shapes we used to emit
	// must not reappear. `in_reply_to` and node-id strings would 404
	// the call against current GitHub.
	assert.NotContains(t, argv, "in_reply_to",
		"in_reply_to is the wrong field name for the documented replies endpoint")
	assert.NotContains(t, argv, "PRRC_",
		"node-id strings are not accepted by the REST replies endpoint")
}

// TestAddReply_PreservesLeadingWhitespace pins the Copilot nit on the
// doc/behaviour mismatch: AddReply's doc promises to trim trailing
// whitespace only, but the implementation used strings.TrimSpace
// which also stripped leading runs. Markdown treats a four-space
// indent as a code block, so silently trimming the left side would
// corrupt a reply the Triager chose to open with one. The body
// passed to gh must preserve the leading indent verbatim while
// still dropping the trailing newline the Triager tends to emit.
func TestAddReply_PreservesLeadingWhitespace(t *testing.T) {
	runner, calls := captureRunner("")
	c := NewClient("owner/repo", WithRunner(runner))

	require.NoError(t, c.AddReply(t.Context(), 42, 0, "    indented block\n"))

	require.Len(t, *calls, 1)
	argv := strings.Join((*calls)[0], " ")
	assert.Contains(t, argv, "--body     indented block",
		"leading whitespace (the Markdown code-block indent) must survive the trim")
	assert.NotContains(t, argv, "indented block\n",
		"trailing newline must still be dropped so gh doesn't reject the payload")
}

func TestAddReply_RejectsInvalidInputs(t *testing.T) {
	c := NewClient("owner/repo", WithRunner(stubRunner("")))

	t.Run("non-positive number", func(t *testing.T) {
		err := c.AddReply(t.Context(), 0, 0, "x")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "pr number")
	})
	t.Run("negative comment id", func(t *testing.T) {
		err := c.AddReply(t.Context(), 1, -1, "x")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "non-negative")
	})
	t.Run("empty body", func(t *testing.T) {
		err := c.AddReply(t.Context(), 1, 0, "   \n")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "body is empty")
	})
}

func TestAddReply_PropagatesGhError(t *testing.T) {
	c := NewClient("owner/repo", WithRunner(errorRunner("gh fell over")))
	err := c.AddReply(t.Context(), 42, 0, "hello")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "gh fell over")
}

// TestParseActionsRunID exercises the URL-shape acceptance and
// rejection rules ParseActionsRunID enforces. The PRCheckFixAgent
// uses the function as the gate that decides whether a status-check
// failure is even a candidate for log-driven remediation — a non-
// Actions URL or a malformed one DEFERs immediately, so getting the
// boundary right matters.
func TestParseActionsRunID(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
		ok   bool
	}{
		{
			name: "canonical actions url",
			in:   "https://github.com/owner/repo/actions/runs/123456789",
			want: "123456789",
			ok:   true,
		},
		{
			name: "actions url with job suffix",
			in:   "https://github.com/owner/repo/actions/runs/123/job/456",
			want: "123",
			ok:   true,
		},
		{
			name: "actions url with query and fragment",
			in:   "https://github.com/owner/repo/actions/runs/42?check_suite_focus=true#step:1:1",
			want: "42",
			ok:   true,
		},
		{
			name: "ghe host accepted",
			in:   "https://github.example.com/owner/repo/actions/runs/9",
			want: "9",
			ok:   true,
		},
		{
			name: "actions url with trailing slash",
			in:   "https://github.com/owner/repo/actions/runs/77/",
			want: "77",
			ok:   true,
		},
		{
			name: "legacy commit-status target url rejected",
			in:   "https://travis-ci.example.com/owner/repo/builds/9001",
			ok:   false,
		},
		{
			name: "commit checks page rejected",
			in:   "https://github.com/owner/repo/commit/abc/checks",
			ok:   false,
		},
		// Boundary case the reviewer flagged: a third-party CI's
		// targetUrl whose path imitates the Actions shape. Without
		// the host check, the parser would happily extract `123` and
		// the agent would then run `gh run view 123` against the
		// configured repo, fetching logs for a completely unrelated
		// workflow run. Must be rejected on host grounds.
		{
			name: "non-github host with actions-shaped path rejected",
			in:   "https://circleci.example.com/owner/repo/actions/runs/123",
			ok:   false,
		},
		{
			name: "jenkins host with actions-shaped path rejected",
			in:   "https://jenkins.example.com/owner/repo/actions/runs/456/job/789",
			ok:   false,
		},
		// Lookalike host — `evilgithub.com` does not have `github` as
		// its first DNS label, so the GHE prefix check must reject
		// it even though "github" appears as a substring.
		{
			name: "lookalike host rejected",
			in:   "https://evilgithub.com/owner/repo/actions/runs/999",
			ok:   false,
		},
		// Path-shape boundary: same Actions tail, but missing the
		// owner/repo prefix at the path root. The anchored regex
		// must reject this even when the host is github.com.
		{
			name: "actions path without owner/repo prefix rejected",
			in:   "https://github.com/actions/runs/123",
			ok:   false,
		},
		{
			name: "actions path nested deeper than owner/repo rejected",
			in:   "https://github.com/owner/repo/sub/actions/runs/123",
			ok:   false,
		},
		{
			name: "empty",
			in:   "",
			ok:   false,
		},
		{
			name: "whitespace only",
			in:   "   ",
			ok:   false,
		},
		{
			name: "garbage rejected",
			in:   "not a url at all",
			ok:   false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ParseActionsRunID(tc.in)
			assert.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, tc.want, got)
			}
		})
	}
}

// TestSanitizeFailedJobLogs verifies the two contracts the agent
// relies on: ANSI escapes are stripped, and oversized payloads are
// truncated from the HEAD (preserving the tail where the actionable
// failure lives).
func TestSanitizeFailedJobLogs(t *testing.T) {
	t.Run("strips ansi colour escapes", func(t *testing.T) {
		raw := []byte("\x1b[31mFAIL\x1b[0m: assertion failed at line 42\n")
		got := SanitizeFailedJobLogs(raw)
		assert.Equal(t, "FAIL: assertion failed at line 42\n", got)
	})

	t.Run("under limit passes through", func(t *testing.T) {
		raw := []byte("compact failure stanza")
		got := SanitizeFailedJobLogs(raw)
		assert.Equal(t, "compact failure stanza", got)
	})

	t.Run("oversized payload keeps the tail with marker", func(t *testing.T) {
		// Build a payload twice the limit. The TAIL carries a sentinel
		// the agent expects to see; the head is filler that should be
		// truncated.
		head := strings.Repeat("h", FailedJobLogsLimit)
		tail := "PANIC: nil pointer dereference at line 42\n"
		raw := []byte(head + tail)
		got := SanitizeFailedJobLogs(raw)
		assert.Contains(t, got, tail, "tail of oversize payload must survive truncation")
		assert.Contains(t, got, "[truncated", "truncation marker must appear so the LLM sees a clear cut")
		// The retained body should not exceed the limit by more than
		// the truncation-marker prefix.
		assert.LessOrEqual(t, len(got), FailedJobLogsLimit+128,
			"sanitised body should fit inside the budget plus the small truncation marker")
	})

	t.Run("empty input yields empty output", func(t *testing.T) {
		assert.Equal(t, "", SanitizeFailedJobLogs(nil))
		assert.Equal(t, "", SanitizeFailedJobLogs([]byte{}))
	})
}

// TestGetFailedJobLogs_HappyPath confirms the gh argv shape and that
// the response is sanitised through SanitizeFailedJobLogs before
// being returned to the caller.
func TestGetFailedJobLogs_HappyPath(t *testing.T) {
	runner, calls := captureRunner("\x1b[31mFAIL\x1b[0m: assertion failed\n")
	c := NewClient("owner/repo", WithRunner(runner))

	got, err := c.GetFailedJobLogs(t.Context(), "12345")
	require.NoError(t, err)
	assert.Equal(t, "FAIL: assertion failed\n", got)

	require.Len(t, *calls, 1)
	argv := strings.Join((*calls)[0], " ")
	assert.Contains(t, argv, "gh run view 12345")
	assert.Contains(t, argv, "--repo owner/repo")
	assert.Contains(t, argv, "--log-failed")
}

// TestGetFailedJobLogs_RejectsEmptyRunID covers the boundary check.
// Caller bugs (an empty run id from a missed ParseActionsRunID
// fallthrough) must surface as an error rather than shelling out to
// gh which would print a less-helpful message.
func TestGetFailedJobLogs_RejectsEmptyRunID(t *testing.T) {
	c := NewClient("owner/repo", WithRunner(stubRunner("")))
	_, err := c.GetFailedJobLogs(t.Context(), "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "run id is required")

	_, err = c.GetFailedJobLogs(t.Context(), "   ")
	require.Error(t, err)
}

// TestGetFailedJobLogs_PropagatesGhError ensures gh CLI failures
// surface as a wrapped error so the caller can DEFER rather than
// silently treating an empty payload as a triage signal.
func TestGetFailedJobLogs_PropagatesGhError(t *testing.T) {
	c := NewClient("owner/repo", WithRunner(errorRunner("gh: not authenticated")))
	_, err := c.GetFailedJobLogs(t.Context(), "1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "gh: not authenticated")
}

// avoid unused-import bumps when this file is the only consumer of
// the `time` package in a future trimming pass.
var _ = time.Time{}
