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
