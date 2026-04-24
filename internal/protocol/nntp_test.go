package protocol

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFormatArticle_Complete(t *testing.T) {
	a := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[run-a1b2] hc-8vk — refine complete",
		MessageID:  "<abc@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Parent:     "",
		Repo:       "myapp",
		Body:       "# Refined Spec\n\nThe feature should do X.",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)

	// Verify header/body separation.
	assert.Contains(t, raw, "\r\n\r\n")

	// Verify standard headers.
	assert.Contains(t, raw, "From: refine@honeycomb.local\r\n")
	assert.Contains(t, raw, "Newsgroups: honeycomb.myapp.pipeline.refine\r\n")
	assert.Contains(t, raw, "Subject: [run-a1b2] hc-8vk — refine complete\r\n")
	assert.Contains(t, raw, "Message-ID: <abc@honeycomb.local>\r\n")
	assert.Contains(t, raw, "Date: Wed, 26 Mar 2026 14:30:00 -0500\r\n")

	// Verify custom headers.
	assert.Contains(t, raw, "X-Honeycomb-Stage: refine\r\n")
	assert.Contains(t, raw, "X-Honeycomb-Run: run-a1b2\r\n")
	assert.Contains(t, raw, "X-Honeycomb-Ticket: hc-8vk\r\n")
	assert.Contains(t, raw, "X-Honeycomb-Status: complete\r\n")
	assert.Contains(t, raw, "X-Honeycomb-Repo: myapp\r\n")

	// Parent header should be absent when empty.
	assert.NotContains(t, raw, "X-Honeycomb-Parent")

	// Verify body comes after blank line with CRLF-canonicalized content.
	parts := strings.SplitN(raw, "\r\n\r\n", 2)
	require.Len(t, parts, 2)
	assert.Equal(t, "# Refined Spec\r\n\r\nThe feature should do X.", parts[1])
}

func TestFormatArticle_WithParent(t *testing.T) {
	a := Article{
		From:       "analyze@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.analyze",
		Subject:    "[run-a1b2] hc-8vk — analyze complete",
		MessageID:  "<def@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:35:00 -0500",
		Stage:      StageAnalyze,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Parent:     "<abc@honeycomb.local>",
		Repo:       "myapp",
		Body:       "# Implementation Plan\n\n1. Do this\n2. Do that",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, raw, "X-Honeycomb-Parent: <abc@honeycomb.local>\r\n")
}

// TestFormatArticle_WithThreadingHeaders verifies the optional RFC 5322
// In-Reply-To and References headers are emitted and round-trip through
// ParseArticle. These give stock NNTP readers (and any federating relay)
// the conventional parent chain alongside X-Honeycomb-Parent.
func TestFormatArticle_WithThreadingHeaders(t *testing.T) {
	a := Article{
		From:       "operator@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.review",
		Subject:    "[review] run-xyz gate-review",
		MessageID:  "<feedback@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		InReplyTo:  "<stage-result@honeycomb.local>",
		References: "<stage-assignment@honeycomb.local> <stage-result@honeycomb.local>",
		Stage:      StageReview,
		RunID:      "run-xyz",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Parent:     "<stage-result@honeycomb.local>",
		Repo:       "myapp",
		Body:       "VERDICT: FAIL\n\nneeds more detail",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)

	// Headers should be emitted on the wire.
	assert.Contains(t, raw, "In-Reply-To: <stage-result@honeycomb.local>\r\n")
	assert.Contains(t, raw, "References: <stage-assignment@honeycomb.local> <stage-result@honeycomb.local>\r\n")

	// Round-trip through ParseArticle to ensure both fields survive.
	parsed, err := ParseArticle(raw)
	require.NoError(t, err)
	assert.Equal(t, "<stage-result@honeycomb.local>", parsed.InReplyTo)
	assert.Equal(t, "<stage-assignment@honeycomb.local> <stage-result@honeycomb.local>", parsed.References)
}

// TestFormatArticle_ThreadingHeadersOmittedWhenEmpty pins the
// backward-compat behaviour: articles that don't set the new threading
// fields must not emit the corresponding headers, so existing fixtures
// and round-trips are unaffected.
func TestFormatArticle_ThreadingHeadersOmittedWhenEmpty(t *testing.T) {
	a := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[refine] run-a1b2 complete",
		MessageID:  "<abc@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "body",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)
	assert.NotContains(t, raw, "In-Reply-To")
	assert.NotContains(t, raw, "References:")
}

func TestFormatArticle_Failed(t *testing.T) {
	a := Article{
		From:       "implement@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.implement",
		Subject:    "[run-a1b2] hc-8vk — implement failed",
		MessageID:  "<ghi@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 15:00:00 -0500",
		Stage:      StageImplement,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusFailed,
		Parent:     "<def@honeycomb.local>",
		Repo:       "myapp",
		Body:       "## Partial Output\n\nStarted implementing...\n\n## Error\n\n**Type:** timeout\n**Message:** LLM timed out after 120s",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, raw, "X-Honeycomb-Status: failed\r\n")
	assert.Contains(t, raw, "## Error")
}

func TestFormatArticle_RejectsEmptyRequiredFields(t *testing.T) {
	base := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[run-a1b2] hc-8vk — refine complete",
		MessageID:  "<abc@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "body",
	}
	tests := []struct {
		name  string
		tweak func(a *Article)
		field string
	}{
		{"empty From", func(a *Article) { a.From = "" }, "From"},
		{"empty Newsgroups", func(a *Article) { a.Newsgroups = "" }, "Newsgroups"},
		{"empty Subject", func(a *Article) { a.Subject = "" }, "Subject"},
		{"empty MessageID", func(a *Article) { a.MessageID = "" }, "Message-ID"},
		{"empty Date", func(a *Article) { a.Date = "" }, "Date"},
		{"empty Stage", func(a *Article) { a.Stage = "" }, "X-Honeycomb-Stage"},
		{"empty RunID", func(a *Article) { a.RunID = "" }, "X-Honeycomb-Run"},
		{"empty TicketID", func(a *Article) { a.TicketID = "" }, "X-Honeycomb-Ticket"},
		{"empty Status", func(a *Article) { a.Status = "" }, "X-Honeycomb-Status"},
		{"empty Repo", func(a *Article) { a.Repo = "" }, "X-Honeycomb-Repo"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := base
			tt.tweak(&a)
			_, err := FormatArticle(a)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.field)
		})
	}
}

func TestParseArticle_RoundTrip(t *testing.T) {
	tests := []struct {
		name    string
		article Article
	}{
		{
			name: "complete article without parent",
			article: Article{
				From:       "refine@honeycomb.local",
				Newsgroups: "honeycomb.myapp.pipeline.refine",
				Subject:    "[run-a1b2] hc-8vk — refine complete",
				MessageID:  "<abc@honeycomb.local>",
				Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
				Stage:      StageRefine,
				RunID:      "run-a1b2",
				TicketID:   "hc-8vk",
				Status:     StatusComplete,
				Repo:       "myapp",
				Body:       "# Output\n\nSome content.",
			},
		},
		{
			name: "complete article with parent",
			article: Article{
				From:       "analyze@honeycomb.local",
				Newsgroups: "honeycomb.myapp.pipeline.analyze",
				Subject:    "[run-a1b2] hc-8vk — analyze complete",
				MessageID:  "<def@honeycomb.local>",
				Date:       "Wed, 26 Mar 2026 14:35:00 -0500",
				Stage:      StageAnalyze,
				RunID:      "run-a1b2",
				TicketID:   "hc-8vk",
				Status:     StatusComplete,
				Parent:     "<abc@honeycomb.local>",
				Repo:       "myapp",
				Body:       "# Plan\n\n1. Step one\n2. Step two",
			},
		},
		{
			// Daemon-control articles carry the dedicated StageControl
			// stage and a ControlKind header so the ControlPoller can
			// dispatch on shape without parsing the body. Round-tripping
			// here pins that contract: if either the header or the field
			// goes missing, the thin client's RUN_REQUEST never reaches
			// the broker.
			name: "control run_request article",
			article: Article{
				From:        "hc@honeycomb.local",
				Newsgroups:  "honeycomb.myapp.control",
				Subject:     "run_request: hc-8vk",
				MessageID:   "<ctrl@honeycomb.local>",
				Date:        "Wed, 26 Mar 2026 14:30:00 -0500",
				Stage:       StageControl,
				RunID:       "client-req-12345",
				TicketID:    "hc-8vk",
				Status:      StatusSubmitted,
				Repo:        "myapp",
				ControlKind: ControlKindRunRequest,
				Body:        "Requested-By: hc run\nTicket: hc-8vk\n",
			},
		},
		{
			name: "failed article",
			article: Article{
				From:       "implement@honeycomb.local",
				Newsgroups: "honeycomb.myapp.pipeline.implement",
				Subject:    "[run-a1b2] hc-8vk — implement failed",
				MessageID:  "<ghi@honeycomb.local>",
				Date:       "Wed, 26 Mar 2026 15:00:00 -0500",
				Stage:      StageImplement,
				RunID:      "run-a1b2",
				TicketID:   "hc-8vk",
				Status:     StatusFailed,
				Parent:     "<def@honeycomb.local>",
				Repo:       "myapp",
				Body:       "## Error\n\n**Type:** timeout",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := FormatArticle(tt.article)
			require.NoError(t, err)
			parsed, err := ParseArticle(raw)
			require.NoError(t, err)
			assert.Equal(t, tt.article, parsed)
		})
	}
}

func TestParseArticle_Errors(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty string", ""},
		{"no blank line separator", "From: x\r\nSubject: y"},
		{"missing From", "Newsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\n\r\nbody"},
		{"missing Message-ID", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nDate: d\r\n\r\nbody"},
		{"missing X-Honeycomb-Stage", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"missing X-Honeycomb-Status", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"unknown stage", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: banana\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"unknown status", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: banana\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"missing X-Honeycomb-Run", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"missing X-Honeycomb-Ticket", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"missing X-Honeycomb-Repo", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete\r\n\r\nbody"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseArticle(tt.input)
			assert.Error(t, err)
		})
	}
}

func TestParseArticle_LenientHeaderWhitespace(t *testing.T) {
	// RFC 2822 allows optional whitespace (spaces and tabs) after the colon.
	input := "From:f\r\nNewsgroups:g\r\nSubject:s\r\nMessage-ID:<id>\r\nDate:d\r\nX-Honeycomb-Stage:refine\r\nX-Honeycomb-Run:r\r\nX-Honeycomb-Ticket:t\r\nX-Honeycomb-Status:complete\r\nX-Honeycomb-Repo:repo\r\n\r\nbody"
	a, err := ParseArticle(input)
	require.NoError(t, err)
	assert.Equal(t, "f", a.From)
	assert.Equal(t, StageRefine, a.Stage)
	assert.Equal(t, StatusComplete, a.Status)
}

func TestParseArticle_TabAfterColon(t *testing.T) {
	input := "From:\tf\r\nNewsgroups:\tg\r\nSubject:\ts\r\nMessage-ID:\t<id>\r\nDate:\td\r\nX-Honeycomb-Stage:\trefine\r\nX-Honeycomb-Run:\tr\r\nX-Honeycomb-Ticket:\tt\r\nX-Honeycomb-Status:\tcomplete\r\nX-Honeycomb-Repo:\trepo\r\n\r\nbody"
	a, err := ParseArticle(input)
	require.NoError(t, err)
	assert.Equal(t, "f", a.From)
	assert.Equal(t, StageRefine, a.Stage)
}

func TestParseArticle_CaseInsensitiveHeaders(t *testing.T) {
	input := "from: f\r\nnewsgroups: g\r\nsubject: s\r\nmessage-id: <id>\r\ndate: d\r\nx-honeycomb-stage: refine\r\nx-honeycomb-run: r\r\nx-honeycomb-ticket: t\r\nx-honeycomb-status: complete\r\nx-honeycomb-repo: repo\r\n\r\nbody"
	a, err := ParseArticle(input)
	require.NoError(t, err)
	assert.Equal(t, "f", a.From)
	assert.Equal(t, StageRefine, a.Stage)
	assert.Equal(t, "r", a.RunID)
}

func TestParseArticle_TrailingWhitespace(t *testing.T) {
	// Trailing whitespace on header values should be trimmed so lookups work.
	input := "From: f  \r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine  \r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete  \r\nX-Honeycomb-Repo: repo\r\n\r\nbody"
	a, err := ParseArticle(input)
	require.NoError(t, err)
	assert.Equal(t, "f", a.From)
	assert.Equal(t, StageRefine, a.Stage)
	assert.Equal(t, StatusComplete, a.Status)
}

func TestParseArticle_RejectsHeaderFolding(t *testing.T) {
	input := "From: f\r\n continued\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"
	_, err := ParseArticle(input)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "folding")
}

func TestFormatArticle_RejectsUnknownStageStatus(t *testing.T) {
	base := Article{
		From: "f", Newsgroups: "g", Subject: "s", MessageID: "<id>", Date: "d",
		Stage: StageRefine, RunID: "r", TicketID: "t", Status: StatusComplete, Repo: "repo",
		Body: "body",
	}
	t.Run("unknown stage", func(t *testing.T) {
		a := base
		a.Stage = "banana"
		_, err := FormatArticle(a)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "stage")
	})
	t.Run("unknown status", func(t *testing.T) {
		a := base
		a.Status = "banana"
		_, err := FormatArticle(a)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "status")
	})
}

func TestFormatArticle_CanonicalizesBodyToCRLF(t *testing.T) {
	a := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[run-a1b2] hc-8vk — refine complete",
		MessageID:  "<abc@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "line one\nline two\nline three",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)

	parts := strings.SplitN(raw, "\r\n\r\n", 2)
	require.Len(t, parts, 2)
	body := parts[1]

	assert.Equal(t, "line one\r\nline two\r\nline three", body)
	assert.NotContains(t, strings.ReplaceAll(body, "\r\n", ""), "\n")
}

func TestFormatArticle_BodyWithLoneCR(t *testing.T) {
	a := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[run-a1b2] hc-8vk — refine complete",
		MessageID:  "<abc@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "line one\rline two\rline three",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)

	parts := strings.SplitN(raw, "\r\n\r\n", 2)
	require.Len(t, parts, 2)
	assert.Equal(t, "line one\r\nline two\r\nline three", parts[1])
}

func TestFormatArticle_BodyAlreadyCRLF(t *testing.T) {
	a := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[run-a1b2] hc-8vk — refine complete",
		MessageID:  "<abc@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "line one\r\nline two",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)

	parts := strings.SplitN(raw, "\r\n\r\n", 2)
	require.Len(t, parts, 2)
	assert.Equal(t, "line one\r\nline two", parts[1])
}

func TestParseArticle_RejectsEmptyRequiredHeaders(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty X-Honeycomb-Run", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run: \r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"empty X-Honeycomb-Ticket", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: \r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
		{"whitespace-only X-Honeycomb-Run", "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: refine\r\nX-Honeycomb-Run:   \r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: complete\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseArticle(tt.input)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "missing or empty")
		})
	}
}

func TestFormatArticle_AssignedStatus(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-assign@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Status: assigned")
}

func TestFormatParseArticle_SubmittedStatus(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Task run-abc123: ticket-42",
		MessageID:  "<test-submitted@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusSubmitted,
		Repo:       "test",
		Body:       "# Task\n\nTicket: ticket-42\n",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Status: submitted")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, StatusSubmitted, parsed.Status)
}

func TestFormatParseArticle_AssignmentHeaders(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-assign@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Prompt:     ".honeycomb/prompts/refine.md",
		ResultID:   "<result-abc@honeycomb.local>",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Prompt: .honeycomb/prompts/refine.md")
	assert.Contains(t, formatted, "X-Honeycomb-Result-ID: <result-abc@honeycomb.local>")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, ".honeycomb/prompts/refine.md", parsed.Prompt)
	assert.Equal(t, "<result-abc@honeycomb.local>", parsed.ResultID)
}

func TestFormatParseArticle_RunnerHeader(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-runner@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Runner:     "claude",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Runner: claude")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, "claude", parsed.Runner)
}

func TestFormatParseArticle_BranchHeader(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.implement",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-branch@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageImplement,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Branch:     "honeycomb/run-abc123",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Branch: honeycomb/run-abc123")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, "honeycomb/run-abc123", parsed.Branch)
}

func TestFormatParseArticle_ModelHeader(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-model@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Model:      "gpt-4",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Model: gpt-4")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, "gpt-4", parsed.Model)
}

func TestFormatParseArticle_FeedbackHeader(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.implement",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-feedback@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageImplement,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Feedback:   "<review-result@honeycomb.local>",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Feedback: <review-result@honeycomb.local>")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, "<review-result@honeycomb.local>", parsed.Feedback)
}

func TestFormatParseArticle_FeedbackHeader_OmittedWhenEmpty(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.implement",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-no-feedback@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageImplement,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.NotContains(t, formatted, "X-Honeycomb-Feedback")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Empty(t, parsed.Feedback)
}

func TestFormatParseArticle_EndpointHeader(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-endpoint@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Endpoint:   "http://localhost:1234/v1",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Endpoint: http://localhost:1234/v1")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, "http://localhost:1234/v1", parsed.Endpoint)
}

func TestFormatParseArticle_EndpointHeader_OmittedWhenEmpty(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-no-endpoint@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.NotContains(t, formatted, "X-Honeycomb-Endpoint")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Empty(t, parsed.Endpoint)
}

func TestFormatParseArticle_VerboseHeader(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-verbose@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Verbose:    true,
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Verbose: true")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.True(t, parsed.Verbose)
}

func TestFormatParseArticle_VerboseHeader_OmittedWhenFalse(t *testing.T) {
	a := Article{
		From:       "broker@honeycomb.local",
		Newsgroups: "honeycomb.test.pipeline.refine",
		Subject:    "Assignment run-abc123",
		MessageID:  "<test-no-verbose@honeycomb.local>",
		Date:       "Mon, 04 Apr 2026 12:00:00 +0000",
		Stage:      StageRefine,
		RunID:      "run-abc123",
		TicketID:   "ticket-42",
		Status:     StatusAssigned,
		Repo:       "test",
		Verbose:    false,
		Body:       "",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.NotContains(t, formatted, "X-Honeycomb-Verbose")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.False(t, parsed.Verbose)
}

// TestFormatParseArticle_CategoriesHeader verifies that a gate result
// article carrying non-empty Categories emits X-Honeycomb-Gate-Categories
// as a comma-separated list on the wire and that ParseArticle reconstructs
// the slice verbatim on the receiving end. This pins the wire contract the
// broker and routing engine rely on to make category-aware retry decisions.
func TestFormatParseArticle_CategoriesHeader(t *testing.T) {
	a := Article{
		From:       "review@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.review",
		Subject:    "[run-a1b2] hc-8vk — review failed",
		MessageID:  "<review-failed@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageReview,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusFailed,
		Repo:       "myapp",
		Categories: []string{"verdict_inconsistent", "missing_section"},
		Body:       "VERDICT: FAIL\n",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Gate-Categories: verdict_inconsistent,missing_section\r\n")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, []string{"verdict_inconsistent", "missing_section"}, parsed.Categories)
}

// TestFormatParseArticle_CategoriesHeader_SingleValue covers the common case
// where only one category fires on a gate rejection.
func TestFormatParseArticle_CategoriesHeader_SingleValue(t *testing.T) {
	a := Article{
		From:       "review@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.review",
		Subject:    "[run-a1b2] hc-8vk — review failed",
		MessageID:  "<review-failed-single@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageReview,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusFailed,
		Repo:       "myapp",
		Categories: []string{"verdict_inconsistent"},
		Body:       "VERDICT: FAIL\n",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.Contains(t, formatted, "X-Honeycomb-Gate-Categories: verdict_inconsistent\r\n")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Equal(t, []string{"verdict_inconsistent"}, parsed.Categories)
}

// TestFormatParseArticle_CategoriesHeader_OmittedWhenEmpty pins the
// backward-compat behaviour: articles with no categories must not emit the
// header, so existing round-trips and stored articles remain unaffected and
// downstream routing falls through to the exit-code rules.
func TestFormatParseArticle_CategoriesHeader_OmittedWhenEmpty(t *testing.T) {
	a := Article{
		From:       "implement@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.implement",
		Subject:    "[run-a1b2] hc-8vk — implement complete",
		MessageID:  "<no-categories@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageImplement,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "done",
	}

	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.NotContains(t, formatted, "X-Honeycomb-Gate-Categories")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Empty(t, parsed.Categories)
}

// TestParseArticle_CategoriesHeader_WhitespaceTolerant verifies the parser
// trims whitespace around CSV entries and drops empty tokens. Agents or
// adapters that emit "a, b , ,c" should deserialize to ["a","b","c"] so a
// minor formatting variance doesn't silently break routing matches.
func TestParseArticle_CategoriesHeader_WhitespaceTolerant(t *testing.T) {
	input := "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: review\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: failed\r\nX-Honeycomb-Gate-Categories: verdict_inconsistent ,  missing_section , ,structural_drift\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"

	parsed, err := ParseArticle(input)
	require.NoError(t, err)
	assert.Equal(t, []string{"verdict_inconsistent", "missing_section", "structural_drift"}, parsed.Categories)
}

// TestParseArticle_CategoriesHeader_AbsentYieldsNil verifies an article
// without the header deserializes to a nil Categories slice, preserving the
// zero value so callers can use len(categories)==0 as the "no signal" test.
func TestParseArticle_CategoriesHeader_AbsentYieldsNil(t *testing.T) {
	input := "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: review\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: failed\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"

	parsed, err := ParseArticle(input)
	require.NoError(t, err)
	assert.Nil(t, parsed.Categories)
}

// TestParseArticle_CategoriesHeader_LowercasesTokens pins the canonical
// form the routing evaluator expects. ParseCategoriesFromBody already
// lowercases; the header parser must agree or a producer that emits
// mixed-case tokens (e.g. "Verdict_Inconsistent") would silently miss
// routing rules that are written in the prompt vocabulary's lowercase.
func TestParseArticle_CategoriesHeader_LowercasesTokens(t *testing.T) {
	input := "From: f\r\nNewsgroups: g\r\nSubject: s\r\nMessage-ID: <id>\r\nDate: d\r\nX-Honeycomb-Stage: review\r\nX-Honeycomb-Run: r\r\nX-Honeycomb-Ticket: t\r\nX-Honeycomb-Status: failed\r\nX-Honeycomb-Gate-Categories: Verdict_Inconsistent, DIMENSIONS_MISSING, Superficial_Review\r\nX-Honeycomb-Repo: repo\r\n\r\nbody"

	parsed, err := ParseArticle(input)
	require.NoError(t, err)
	assert.Equal(t, []string{"verdict_inconsistent", "dimensions_missing", "superficial_review"}, parsed.Categories)
}

// TestFormatParseArticle_KnowledgeTypeHeader verifies that compound-
// knowledge articles round-trip the X-Honeycomb-Knowledge-Type header.
// The broker's knowledge fetcher filters on this header, so any drift
// between format and parse (casing, trimming, or omission) would silently
// break type-filtered reads.
func TestFormatParseArticle_KnowledgeTypeHeader(t *testing.T) {
	for _, kt := range []string{KnowledgeTypePattern, KnowledgeTypeTrap, KnowledgeTypeArchitecturalTruth} {
		t.Run(kt, func(t *testing.T) {
			a := Article{
				From:          "compound@honeycomb.local",
				Newsgroups:    "honeycomb.myapp.knowledge",
				Subject:       kt + ": Example",
				MessageID:     "<knowledge-" + kt + "@honeycomb.local>",
				Date:          "Wed, 26 Mar 2026 14:30:00 -0500",
				Stage:         StageCompound,
				RunID:         "run-a1b2",
				TicketID:      "hc-8vk",
				Status:        StatusComplete,
				Repo:          "myapp",
				KnowledgeType: kt,
				Body:          "knowledge body",
			}
			formatted, err := FormatArticle(a)
			require.NoError(t, err)
			assert.Contains(t, formatted, "X-Honeycomb-Knowledge-Type: "+kt+"\r\n")

			parsed, err := ParseArticle(formatted)
			require.NoError(t, err)
			assert.Equal(t, kt, parsed.KnowledgeType)
		})
	}
}

// TestFormatArticle_KnowledgeTypeOmittedWhenEmpty pins the backward-compat
// behaviour: articles with no KnowledgeType must not emit the header, so
// existing stored knowledge articles continue to parse correctly and any
// non-knowledge article round-trips unchanged.
func TestFormatArticle_KnowledgeTypeOmittedWhenEmpty(t *testing.T) {
	a := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[run-a1b2] hc-8vk — refine complete",
		MessageID:  "<no-knowledge-type@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "refine body",
	}
	formatted, err := FormatArticle(a)
	require.NoError(t, err)
	assert.NotContains(t, formatted, "X-Honeycomb-Knowledge-Type")

	parsed, err := ParseArticle(formatted)
	require.NoError(t, err)
	assert.Empty(t, parsed.KnowledgeType)
}

func TestFormatArticle_SanitizesHeaders(t *testing.T) {

	a := Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "injected\r\nEvil-Header: gotcha",
		MessageID:  "<abc@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      StageRefine,
		RunID:      "run-a1b2",
		TicketID:   "hc-8vk",
		Status:     StatusComplete,
		Repo:       "myapp",
		Body:       "safe body",
	}
	raw, err := FormatArticle(a)
	require.NoError(t, err)
	lines := strings.Split(raw, "\r\n")
	for _, line := range lines {
		if strings.HasPrefix(line, "Evil-Header") {
			t.Errorf("injection succeeded: found separate header line %q", line)
		}
	}
}
