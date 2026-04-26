package tui

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/tui/pipeline"
	"github.com/theappiary/honeycomb/internal/tui/toast"
)

func TestBrokerEventStatusMessage_Instrumentation(t *testing.T) {
	tests := []struct {
		name string
		e    broker.BrokerEvent
		want string
	}{
		{
			"triage verdict",
			broker.BrokerEvent{
				Type:         broker.EventTriageVerdict,
				TriageAction: "APPLY",
				PRNumber:     42,
				ThreadRoot:   "PRRC_kwDO_123456789",
			},
			"triage apply: PR #42 — PRRC_kw",
		},
		{
			"dispatch success",
			broker.BrokerEvent{
				Type:        broker.EventDispatchSucceeded,
				Action:      "apply",
				ArtifactRef: "abc123456789",
			},
			"dispatched apply: abc1234",
		},
		{
			"dispatch failure",
			broker.BrokerEvent{
				Type:   broker.EventDispatchFailed,
				Action: "defer",
				Error:  "network timeout",
			},
			"dispatch defer failed: network timeout",
		},
		{
			"pr pushed with branch",
			broker.BrokerEvent{
				Type:   broker.EventPRPushed,
				Branch: "honeycomb/run-abc123",
			},
			"branch pushed: honeycomb/run-abc123",
		},
		{
			"pr pushed without branch",
			broker.BrokerEvent{
				Type: broker.EventPRPushed,
			},
			"branch pushed",
		},
		{
			"pr opened with number",
			broker.BrokerEvent{
				Type:     broker.EventPROpened,
				PRNumber: 42,
				Branch:   "honeycomb/run-abc123",
			},
			"PR opened: #42",
		},
		{
			"pr opened without number falls back to branch",
			broker.BrokerEvent{
				Type:   broker.EventPROpened,
				Branch: "honeycomb/run-xyz",
			},
			"PR opened: honeycomb/run-xyz",
		},
		{
			"pr merged with number",
			broker.BrokerEvent{
				Type:     broker.EventPRMerged,
				PRNumber: 99,
			},
			"PR merged: #99",
		},
		{
			"pr closed with number",
			broker.BrokerEvent{
				Type:     broker.EventPRClosed,
				PRNumber: 7,
			},
			"PR closed: #7",
		},
		{
			"pr reopened with number",
			broker.BrokerEvent{
				Type:     broker.EventPRReopened,
				PRNumber: 7,
			},
			"PR reopened: #7",
		},
		{
			"pr creation failed with branch and reason",
			broker.BrokerEvent{
				Type:            broker.EventPRCreationFailed,
				Branch:          "honeycomb/run-fail",
				PRFailureReason: "push: auth failed",
			},
			"PR creation failed (honeycomb/run-fail): push: auth failed",
		},
		{
			"pr creation failed reason only",
			broker.BrokerEvent{
				Type:            broker.EventPRCreationFailed,
				PRFailureReason: "create: gh exit 1",
			},
			"PR creation failed: create: gh exit 1",
		},
		{
			"pr creation failed branch only",
			broker.BrokerEvent{
				Type:   broker.EventPRCreationFailed,
				Branch: "honeycomb/run-fail",
			},
			"PR creation failed: honeycomb/run-fail",
		},
		{
			"run resurrected with stage",
			broker.BrokerEvent{
				Type:  broker.EventRunResurrected,
				RunID: "run-abc123",
				Stage: "implement",
			},
			"run resurrected: run-abc123 (stage implement)",
		},
		{
			"run resurrected without stage",
			broker.BrokerEvent{
				Type:  broker.EventRunResurrected,
				RunID: "run-abc123",
			},
			"run resurrected: run-abc123",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := brokerEventStatusMessage(pipeline.BrokerEventMsg{Event: tt.e})
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestBrokerEventToast_Instrumentation(t *testing.T) {
	tests := []struct {
		name         string
		e            broker.BrokerEvent
		wantMsg      string
		wantSeverity toast.Severity
		wantOK       bool
	}{
		{
			"dispatch failure warning",
			broker.BrokerEvent{
				Type:   broker.EventDispatchFailed,
				Action: "reply",
				Error:  "ratelimit",
			},
			"dispatch reply failed: ratelimit",
			toast.SeverityWarning,
			true,
		},
		{
			"apply success info",
			broker.BrokerEvent{
				Type:        broker.EventDispatchSucceeded,
				Action:      "apply",
				ArtifactRef: "abc1234",
			},
			"auto-fix applied: abc1234",
			toast.SeverityInfo,
			true,
		},
		{
			"reply success no toast",
			broker.BrokerEvent{
				Type:   broker.EventDispatchSucceeded,
				Action: "reply",
			},
			"",
			toast.SeverityInfo,
			false,
		},
		{
			"pr pushed info",
			broker.BrokerEvent{
				Type:   broker.EventPRPushed,
				Branch: "honeycomb/run-abc123",
			},
			"branch pushed: honeycomb/run-abc123",
			toast.SeverityInfo,
			true,
		},
		{
			"pr pushed without branch",
			broker.BrokerEvent{
				Type: broker.EventPRPushed,
			},
			"branch pushed",
			toast.SeverityInfo,
			true,
		},
		{
			"pr opened info",
			broker.BrokerEvent{
				Type:     broker.EventPROpened,
				PRNumber: 42,
			},
			"PR opened: #42",
			toast.SeverityInfo,
			true,
		},
		{
			"pr merged info",
			broker.BrokerEvent{
				Type:     broker.EventPRMerged,
				PRNumber: 99,
			},
			"PR merged: #99",
			toast.SeverityInfo,
			true,
		},
		{
			"pr closed no toast",
			broker.BrokerEvent{
				Type:     broker.EventPRClosed,
				PRNumber: 7,
			},
			"",
			toast.SeverityInfo,
			false,
		},
		{
			"pr reopened no toast",
			broker.BrokerEvent{
				Type:     broker.EventPRReopened,
				PRNumber: 7,
			},
			"",
			toast.SeverityInfo,
			false,
		},
		{
			"pr creation failed error",
			broker.BrokerEvent{
				Type:            broker.EventPRCreationFailed,
				PRFailureReason: "push: auth failed",
			},
			"PR creation failed: push: auth failed",
			toast.SeverityError,
			true,
		},
		{
			"task completed no toast (handled via PipelineCompleteMsg)",
			broker.BrokerEvent{
				Type:     broker.EventTaskCompleted,
				TicketID: "hc-42",
			},
			"",
			toast.SeverityInfo,
			false,
		},
		{
			"task failed no toast (handled via PipelineErrorMsg)",
			broker.BrokerEvent{
				Type:     broker.EventTaskFailed,
				TicketID: "hc-42",
			},
			"",
			toast.SeverityInfo,
			false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg, sev, ok := brokerEventToast(pipeline.BrokerEventMsg{Event: tt.e})
			assert.Equal(t, tt.wantMsg, msg)
			assert.Equal(t, tt.wantSeverity, sev)
			assert.Equal(t, tt.wantOK, ok)
		})
	}
}
