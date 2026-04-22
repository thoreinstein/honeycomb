package github

import (
	"context"
	"fmt"
	"testing"
	"time"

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
			{"id": 100, "author": {"login": "bob"}, "body": "nice", "createdAt": "2026-04-22T09:15:00Z"},
			{"id": 101, "author": {"login": "carol"}, "body": "fix this", "createdAt": "2026-04-22T09:20:00Z"}
		],
		"reviews": [
			{"id": 200, "author": {"login": "dave"}, "state": "APPROVED", "body": "lgtm", "submittedAt": "2026-04-22T09:30:00Z"},
			{"id": 201, "author": {"login": "erin"}, "state": "CHANGES_REQUESTED", "body": "no", "submittedAt": "2026-04-22T09:45:00Z"}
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
		assert.Equal(t, int64(100), pr.Comments[0].ID)
		assert.Equal(t, "bob", pr.Comments[0].Author)
		require.Len(t, pr.Reviews, 2)
		assert.Equal(t, int64(200), pr.Reviews[0].ID)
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

	require.Len(t, *calls, 1)
	assert.Equal(t, []string{
		"gh", "pr", "view", "42",
		"--repo", "theappiary/honeycomb",
		"--json", prFields,
	}, (*calls)[0])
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
