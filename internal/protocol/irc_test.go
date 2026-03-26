package protocol

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFormatSignal_AllTypes(t *testing.T) {
	tests := []struct {
		name string
		msg  IRCMessage
		want string
	}{
		{
			name: "STAGE_STARTED (no msgid)",
			msg: IRCMessage{
				Signal:   SignalStageStarted,
				RunID:    "run-a1b2",
				TicketID: "hc-8vk",
				Stage:    StageRefine,
			},
			want: "PRIVMSG #honeycomb :STAGE_STARTED run=run-a1b2 ticket=hc-8vk stage=refine",
		},
		{
			name: "STAGE_COMPLETE (with msgid)",
			msg: IRCMessage{
				Signal:    SignalStageComplete,
				RunID:     "run-a1b2",
				TicketID:  "hc-8vk",
				Stage:     StageRefine,
				MessageID: "<abc@honeycomb.local>",
			},
			want: "PRIVMSG #honeycomb :STAGE_COMPLETE run=run-a1b2 ticket=hc-8vk stage=refine msgid=<abc@honeycomb.local>",
		},
		{
			name: "STAGE_FAILED (with msgid)",
			msg: IRCMessage{
				Signal:    SignalStageFailed,
				RunID:     "run-x9z",
				TicketID:  "hc-123",
				Stage:     StageImplement,
				MessageID: "<def@honeycomb.local>",
			},
			want: "PRIVMSG #honeycomb :STAGE_FAILED run=run-x9z ticket=hc-123 stage=implement msgid=<def@honeycomb.local>",
		},
		{
			name: "STAGE_RETRY (no msgid)",
			msg: IRCMessage{
				Signal:   SignalStageRetry,
				RunID:    "run-a1b2",
				TicketID: "hc-8vk",
				Stage:    StageReview,
			},
			want: "PRIVMSG #honeycomb :STAGE_RETRY run=run-a1b2 ticket=hc-8vk stage=review",
		},
		{
			name: "ROUTE_DECISION (with msgid)",
			msg: IRCMessage{
				Signal:    SignalRouteDecision,
				RunID:     "run-a1b2",
				TicketID:  "hc-8vk",
				Stage:     StageAnalyze,
				MessageID: "<ghi@honeycomb.local>",
			},
			want: "PRIVMSG #honeycomb :ROUTE_DECISION run=run-a1b2 ticket=hc-8vk stage=analyze msgid=<ghi@honeycomb.local>",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := FormatSignal(tt.msg)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestFormatSignal_RejectsInvalid(t *testing.T) {
	tests := []struct {
		name string
		msg  IRCMessage
	}{
		{"unknown signal", IRCMessage{Signal: "BOGUS", RunID: "r", TicketID: "t", Stage: StageRefine}},
		{"unknown stage", IRCMessage{Signal: SignalStageStarted, RunID: "r", TicketID: "t", Stage: "banana"}},
		{"empty run", IRCMessage{Signal: SignalStageStarted, RunID: "", TicketID: "t", Stage: StageRefine}},
		{"empty ticket", IRCMessage{Signal: SignalStageStarted, RunID: "r", TicketID: "", Stage: StageRefine}},
		{"STAGE_STARTED with msgid", IRCMessage{Signal: SignalStageStarted, RunID: "r", TicketID: "t", Stage: StageRefine, MessageID: "<x>"}},
		{"STAGE_COMPLETE without msgid", IRCMessage{Signal: SignalStageComplete, RunID: "r", TicketID: "t", Stage: StageRefine}},
		{"run with space", IRCMessage{Signal: SignalStageStarted, RunID: "run a1b2", TicketID: "t", Stage: StageRefine}},
		{"ticket with tab", IRCMessage{Signal: SignalStageStarted, RunID: "r", TicketID: "hc\t8vk", Stage: StageRefine}},
		{"msgid with space", IRCMessage{Signal: SignalStageComplete, RunID: "r", TicketID: "t", Stage: StageRefine, MessageID: "<abc @honeycomb.local>"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := FormatSignal(tt.msg)
			assert.Error(t, err)
		})
	}
}

func TestParseSignal_RoundTrip(t *testing.T) {
	tests := []struct {
		name string
		msg  IRCMessage
	}{
		{
			name: "STAGE_STARTED round-trip",
			msg: IRCMessage{
				Signal:   SignalStageStarted,
				RunID:    "run-a1b2",
				TicketID: "hc-8vk",
				Stage:    StageRefine,
			},
		},
		{
			name: "STAGE_COMPLETE round-trip",
			msg: IRCMessage{
				Signal:    SignalStageComplete,
				RunID:     "run-a1b2",
				TicketID:  "hc-8vk",
				Stage:     StageRefine,
				MessageID: "<abc@honeycomb.local>",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := FormatSignal(tt.msg)
			require.NoError(t, err)
			parsed, err := ParseSignal(raw)
			require.NoError(t, err)
			assert.Equal(t, tt.msg, parsed)
		})
	}
}

func TestParseSignal_Errors(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty string", ""},
		{"no prefix", "STAGE_COMPLETE run=a ticket=b stage=c"},
		{"unknown signal", "PRIVMSG #honeycomb :UNKNOWN run=a ticket=b stage=c"},
		{"missing run", "PRIVMSG #honeycomb :STAGE_STARTED ticket=b stage=c"},
		{"missing ticket", "PRIVMSG #honeycomb :STAGE_STARTED run=a stage=c"},
		{"missing stage", "PRIVMSG #honeycomb :STAGE_STARTED run=a ticket=b"},
		{"unknown stage", "PRIVMSG #honeycomb :STAGE_STARTED run=a ticket=b stage=banana"},
		{"input contains CR/LF", "PRIVMSG #honeycomb :STAGE_STARTED run=a\r\n ticket=b stage=refine"},
		{"STAGE_COMPLETE missing msgid", "PRIVMSG #honeycomb :STAGE_COMPLETE run=a ticket=b stage=refine"},
		{"STAGE_COMPLETE empty msgid", "PRIVMSG #honeycomb :STAGE_COMPLETE run=a ticket=b stage=refine msgid="},
		{"STAGE_FAILED missing msgid", "PRIVMSG #honeycomb :STAGE_FAILED run=a ticket=b stage=refine"},
		{"ROUTE_DECISION missing msgid", "PRIVMSG #honeycomb :ROUTE_DECISION run=a ticket=b stage=refine"},
		{"STAGE_STARTED with msgid", "PRIVMSG #honeycomb :STAGE_STARTED run=a ticket=b stage=refine msgid=<x@honeycomb.local>"},
		{"STAGE_RETRY with msgid", "PRIVMSG #honeycomb :STAGE_RETRY run=a ticket=b stage=refine msgid=<x@honeycomb.local>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseSignal(tt.input)
			assert.Error(t, err)
		})
	}
}

func TestFormatSignal_SanitizesValues(t *testing.T) {
	msg := IRCMessage{
		Signal:   SignalStageStarted,
		RunID:    "run\r\n-injected",
		TicketID: "hc-8vk",
		Stage:    StageRefine,
	}
	got, err := FormatSignal(msg)
	require.NoError(t, err)
	assert.NotContains(t, got, "\r")
	assert.NotContains(t, got, "\n")
	assert.Contains(t, got, "run=run-injected")
}

func TestFormatSignal_FitsIRCLimit(t *testing.T) {
	msg := IRCMessage{
		Signal:    SignalStageComplete,
		RunID:     "run-a1b2c3d4e5f6",
		TicketID:  "hc-8vk",
		Stage:     StageImplement,
		MessageID: "<550e8400-e29b-41d4-a716-446655440000@honeycomb.local>",
	}
	got, err := FormatSignal(msg)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(got)+2, 512)
}
