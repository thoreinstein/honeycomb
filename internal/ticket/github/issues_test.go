package github

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingIssueRunner captures every gh invocation and returns the
// queued response (output, err) for each call. Tests use it to
// assert both the outgoing argv (so the prefix is stripped before
// the gh call) and the parsed response shape.
type recordingIssueRunner struct {
	calls    [][]string
	response func(args []string) ([]byte, error)
}

func newRecordingIssueRunner(resp func(args []string) ([]byte, error)) *recordingIssueRunner {
	return &recordingIssueRunner{response: resp}
}

func (r *recordingIssueRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	call := append([]string{name}, args...)
	r.calls = append(r.calls, call)
	return r.response(args)
}

// TestStripTicketPrefix pins the ID-validation contract: only IDs
// of the form "gh-<digits>" are accepted, with whitespace tolerated
// at the boundary. This is the single point that protects the
// pipeline's slug-based naming from leaking bare GitHub numbers
// into newsgroups and worktree paths.
func TestStripTicketPrefix(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		want    string
		wantErr string
	}{
		{name: "happy path", input: "gh-42", want: "42"},
		{name: "trims whitespace", input: "  gh-7\n", want: "7"},
		{name: "rejects empty", input: "", wantErr: "ticket id is required"},
		{name: "rejects whitespace only", input: "   ", wantErr: "ticket id is required"},
		{name: "rejects missing prefix", input: "42", wantErr: "missing"},
		{name: "rejects beads-shaped id", input: "hc-4ni.7", wantErr: "missing"},
		{name: "rejects non-numeric tail", input: "gh-abc", wantErr: "non-numeric"},
		{name: "rejects leading zero", input: "gh-042", wantErr: "non-numeric"},
		{name: "rejects gh- only", input: "gh-", wantErr: "non-numeric"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := stripTicketPrefix(tc.input)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestIssueClient_Fetch covers the happy path: the prefix is
// stripped before the gh call, the response is decoded into an
// IssueDetails, and the returned ID re-applies the prefix so it
// round-trips with the input.
func TestIssueClient_Fetch(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return []byte(`{"number":42,"title":"Fix bug","body":"Body text","state":"OPEN","assignees":[],"labels":[{"name":"bug"},{"name":"high"}]}`), nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))

	got, err := c.Fetch(context.Background(), "gh-42")
	require.NoError(t, err)
	assert.Equal(t, "gh-42", got.ID, "returned ID must carry the synthetic prefix so it round-trips with the input")
	assert.Equal(t, "Fix bug", got.Title)
	assert.Equal(t, "Body text", got.Description)
	assert.Equal(t, []string{"bug", "high"}, got.Labels)

	require.Len(t, runner.calls, 1)
	argv := runner.calls[0]
	assert.Equal(t, "gh", argv[0])
	assert.Contains(t, argv, "issue")
	assert.Contains(t, argv, "view")
	assert.Contains(t, argv, "42", "gh must receive the bare numeric form, not the prefixed id")
	assert.NotContains(t, strings.Join(argv, " "), "gh-42",
		"prefixed form must never leak into the gh argv")
}

// TestIssueClient_Fetch_RejectsUnprefixedID guards the boundary:
// passing a bare GitHub number into Fetch must fail before
// shelling out to gh, because honouring it would let unprefixed
// IDs slip into newsgroup paths.
func TestIssueClient_Fetch_RejectsUnprefixedID(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		t.Fatal("runner must not be invoked with an invalid id")
		return nil, nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	_, err := c.Fetch(context.Background(), "42")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing")
}

// TestIssueClient_Fetch_GHFailure surfaces gh CLI errors verbatim
// so the operator sees the underlying failure cause.
func TestIssueClient_Fetch_GHFailure(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return nil, errors.New("exit status 1: not found")
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	_, err := c.Fetch(context.Background(), "gh-99")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "github fetch issue gh-99")
	assert.Contains(t, err.Error(), "not found")
}

// TestIssueClient_Fetch_MalformedJSON exercises the parse-error
// branch — the wrapping error names the operation so the operator
// can correlate it with the fetch.
func TestIssueClient_Fetch_MalformedJSON(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return []byte("not json"), nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	_, err := c.Fetch(context.Background(), "gh-1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse")
}

// TestIssueClient_Close_Success pins the strip-and-dispatch path:
// the prefixed id never leaks into the argv, and the bare numeric
// id reaches gh.
func TestIssueClient_Close_Success(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return nil, nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	require.NoError(t, c.Close(context.Background(), "gh-7"))

	require.Len(t, runner.calls, 1)
	argv := runner.calls[0]
	assert.Equal(t, "gh", argv[0])
	assert.Contains(t, argv, "close")
	assert.Contains(t, argv, "7")
	assert.NotContains(t, strings.Join(argv, " "), "gh-7")
}

// TestIssueClient_Close_AlreadyClosed mirrors TicketCloser's
// idempotency contract: gh emits "already been closed" when the
// issue is already in the closed state, and the adapter must
// swallow that into a nil error so retries are safe.
func TestIssueClient_Close_AlreadyClosed(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return nil, errors.New("exit status 1: ! issue has already been closed")
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	assert.NoError(t, c.Close(context.Background(), "gh-7"),
		"already-closed must be silently swallowed for idempotency")
}

// TestIssueClient_Close_RealError surfaces non-already-closed gh
// failures so the operator sees the real cause (auth failure,
// missing CLI, unknown issue).
func TestIssueClient_Close_RealError(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return nil, errors.New("exit status 1: HTTP 401 Bad credentials")
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	err := c.Close(context.Background(), "gh-7")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Bad credentials")
}

// TestIssueClient_Close_RejectsUnprefixedID guards the same boundary
// as Fetch's variant: prefix violation must fail before dispatching.
func TestIssueClient_Close_RejectsUnprefixedID(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		t.Fatal("runner must not be invoked with an invalid id")
		return nil, nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	require.Error(t, c.Close(context.Background(), "7"))
}

// TestIssueClient_Create_Happy pins the success path: gh's
// stdout (the new issue URL) is parsed for the trailing number
// and the returned ID carries the synthetic prefix.
func TestIssueClient_Create_Happy(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return []byte("Creating issue in owner/repo\n\nhttps://github.com/owner/repo/issues/123\n"), nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))

	id, err := c.Create(context.Background(), IssueCreateRequest{
		Title:  "Follow-up: handle nil err",
		Body:   "Discovered while reviewing PR.",
		Labels: []string{"bug", "follow-up"},
	})
	require.NoError(t, err)
	assert.Equal(t, "gh-123", id, "created id must carry the synthetic prefix")

	require.Len(t, runner.calls, 1)
	argv := runner.calls[0]
	joined := strings.Join(argv, " ")
	assert.Contains(t, joined, "issue create")
	assert.Contains(t, joined, "--title Follow-up: handle nil err")
	assert.Contains(t, joined, "--label bug")
	assert.Contains(t, joined, "--label follow-up")
	assert.NotContains(t, joined, "Discovered from",
		"empty ParentID must skip the body footer entirely")
}

// TestIssueClient_Create_AppendsParentFooter exercises the
// ParentID footer: GitHub has no native dependency relation, so
// the adapter records "Discovered from: <id>" in the body for
// operator traceability.
func TestIssueClient_Create_AppendsParentFooter(t *testing.T) {
	var capturedBody string
	runner := newRecordingIssueRunner(func(args []string) ([]byte, error) {
		// Find the --body argument's value.
		for i, a := range args {
			if a == "--body" && i+1 < len(args) {
				capturedBody = args[i+1]
				break
			}
		}
		return []byte("https://github.com/owner/repo/issues/9\n"), nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))

	_, err := c.Create(context.Background(), IssueCreateRequest{
		Title:    "Follow-up",
		Body:     "Found while reviewing.",
		ParentID: "gh-100",
	})
	require.NoError(t, err)
	assert.Contains(t, capturedBody, "Found while reviewing.")
	assert.Contains(t, capturedBody, "Discovered from: gh-100")
}

// TestIssueClient_Create_RejectsEmptyTitle pins the boundary
// validation: gh would reject server-side, but failing early keeps
// the broker's error path clean.
func TestIssueClient_Create_RejectsEmptyTitle(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		t.Fatal("runner must not be invoked with empty title")
		return nil, nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	_, err := c.Create(context.Background(), IssueCreateRequest{Title: "   "})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "title is required")
}

// TestIssueClient_Create_SkipsEmptyLabels guards against the
// caller-bug case where Labels contains "" — gh would surface a
// confusing error, so we filter empties at the boundary.
func TestIssueClient_Create_SkipsEmptyLabels(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return []byte("https://github.com/owner/repo/issues/4\n"), nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))

	_, err := c.Create(context.Background(), IssueCreateRequest{
		Title:  "T",
		Labels: []string{"", "  ", "real"},
	})
	require.NoError(t, err)
	require.Len(t, runner.calls, 1)
	argv := runner.calls[0]
	count := 0
	for i, a := range argv {
		if a == "--label" && i+1 < len(argv) {
			count++
			assert.Equal(t, "real", argv[i+1])
		}
	}
	assert.Equal(t, 1, count, "exactly one --label flag should reach gh after empty filtering")
}

// TestIssueClient_Create_GHFailure surfaces the underlying gh
// error so operators see auth / network failures clearly.
func TestIssueClient_Create_GHFailure(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return nil, errors.New("exit status 1: HTTP 422")
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	_, err := c.Create(context.Background(), IssueCreateRequest{Title: "T"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "github create issue")
}

// TestIssueClient_Create_UnparseableOutput guards against gh
// emitting an unexpected stdout shape — the adapter must not
// silently return an empty id.
func TestIssueClient_Create_UnparseableOutput(t *testing.T) {
	runner := newRecordingIssueRunner(func(_ []string) ([]byte, error) {
		return []byte("Some unrelated text\n"), nil
	})
	c := NewIssueClient("owner/repo", WithIssueRunner(runner.Run))
	_, err := c.Create(context.Background(), IssueCreateRequest{Title: "T"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not parse issue URL")
}

// TestParseIssueCreateOutput covers the URL-parsing rules
// documented on parseIssueCreateOutput. Each case pins one rule.
func TestParseIssueCreateOutput(t *testing.T) {
	cases := []struct {
		name    string
		out     string
		want    int
		wantErr bool
	}{
		{name: "single line URL", out: "https://github.com/owner/repo/issues/42\n", want: 42},
		{name: "preamble plus URL", out: "Creating issue\nhttps://github.com/owner/repo/issues/7\n", want: 7},
		{name: "trailing path tolerated", out: "https://github.com/owner/repo/issues/8/comments\n", want: 8},
		{name: "trailing fragment tolerated", out: "https://github.com/owner/repo/issues/9#abc\n", want: 9},
		{name: "GHE host accepted", out: "https://github.example.com/owner/repo/issues/3\n", want: 3},
		{name: "no URL", out: "Creating issue ...\n", wantErr: true},
		{name: "empty", out: "", wantErr: true},
		{name: "non-positive number", out: "https://github.com/owner/repo/issues/0\n", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseIssueCreateOutput([]byte(tc.out))
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
