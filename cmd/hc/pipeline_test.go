package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// TestPipelineNewsgroups_IncludesVerboseForOptedInStages is the regression
// cover for the review finding that verbose posts were failing on a real
// leafnode substrate because their newsgroups were never registered via
// EnsureNewsgroups. Leafnode refuses POSTs to unprovisioned groups, so every
// newsgroup the agent may post to must appear in the output of this helper.
func TestPipelineNewsgroups_IncludesVerboseForOptedInStages(t *testing.T) {
	stages := []protocol.Stage{
		protocol.StageRefine,
		protocol.StageAnalyze,
		protocol.StageImplement,
	}

	// Only analyze opts into verbose capture. The function must emit a
	// verbose newsgroup for that stage and no others.
	verboseFor := func(s protocol.Stage) bool {
		return s == protocol.StageAnalyze
	}

	got := pipelineNewsgroups("testrepo", stages, verboseFor)

	want := []string{
		"honeycomb.testrepo.pipeline.refine",
		"honeycomb.testrepo.pipeline.analyze",
		"honeycomb.testrepo.pipeline.verbose.analyze",
		"honeycomb.testrepo.pipeline.implement",
		"honeycomb.testrepo.knowledge",
	}
	assert.Equal(t, want, got,
		"verbose newsgroups must be registered for opted-in stages so leafnode accepts POSTs")
}

// TestPipelineNewsgroups_AllVerbose covers the capture.verbose=true pipeline
// default: every stage gets a verbose newsgroup in addition to its primary.
func TestPipelineNewsgroups_AllVerbose(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine, protocol.StageReview}
	verboseFor := func(protocol.Stage) bool { return true }

	got := pipelineNewsgroups("repo", stages, verboseFor)

	want := []string{
		"honeycomb.repo.pipeline.refine",
		"honeycomb.repo.pipeline.verbose.refine",
		"honeycomb.repo.pipeline.review",
		"honeycomb.repo.pipeline.verbose.review",
		"honeycomb.repo.knowledge",
	}
	assert.Equal(t, want, got)
}

// TestPipelineNewsgroups_NoVerbose covers the default pipeline where no
// stage opts into verbose capture — no verbose newsgroups should be
// registered, matching the pre-feature behaviour.
func TestPipelineNewsgroups_NoVerbose(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze}
	verboseFor := func(protocol.Stage) bool { return false }

	got := pipelineNewsgroups("repo", stages, verboseFor)

	want := []string{
		"honeycomb.repo.pipeline.refine",
		"honeycomb.repo.pipeline.analyze",
		"honeycomb.repo.knowledge",
	}
	assert.Equal(t, want, got)
	for _, g := range got {
		assert.NotContains(t, g, "pipeline.verbose.",
			"no verbose newsgroup should be registered when no stage opts in")
	}
}

// TestPipelineNewsgroups_NilVerboseFunc guards against a nil callback
// crashing the setup path. A nil verboseFor is treated as "no stage opts in".
func TestPipelineNewsgroups_NilVerboseFunc(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine}

	got := pipelineNewsgroups("repo", stages, nil)

	want := []string{
		"honeycomb.repo.pipeline.refine",
		"honeycomb.repo.knowledge",
	}
	assert.Equal(t, want, got)
}

// TestBuildPRPoller_NoopStore_DisablesPoller covers the short-circuit
// that protects against running the PR poller when no RunStore is
// configured — without persistence the poller would re-announce every
// historical comment on every cold start. Regression guard for the
// hc-4ni.1 production-wiring review finding: the poller must NEVER be
// wired when Dolt is unavailable, otherwise the fallback path produces
// a noisy event stream instead of a silent skip.
func TestBuildPRPoller_NoopStore_DisablesPoller(t *testing.T) {
	poller, repo := buildPRPoller(context.Background(), &config.Config{}, &broker.NoopRunStore{}, func(broker.BrokerEvent) {})
	assert.Nil(t, poller, "NoopRunStore must produce no poller")
	assert.Empty(t, repo, "no repo should be reported when polling is disabled")
}

// TestBuildPRPoller_NilStore_DisablesPoller mirrors the NoopRunStore
// guard for the explicit-nil case. The production code path never
// passes nil today (config cascade always returns at minimum a noop
// store), but a future refactor that drops the noop middleman must
// still fail safely.
func TestBuildPRPoller_NilStore_DisablesPoller(t *testing.T) {
	poller, repo := buildPRPoller(context.Background(), &config.Config{}, nil, func(broker.BrokerEvent) {})
	assert.Nil(t, poller)
	assert.Empty(t, repo)
}
