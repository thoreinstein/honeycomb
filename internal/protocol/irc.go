package protocol

import (
	"fmt"
	"strings"
)

// ircPrefix is the fixed prefix for all pipeline signals.
const ircPrefix = "PRIVMSG " + IRCChannel + " :"

// validSignals maps signal strings to their typed constant for validation.
var validSignals = map[string]Signal{
	string(SignalStageStarted):  SignalStageStarted,
	string(SignalStageComplete): SignalStageComplete,
	string(SignalStageFailed):   SignalStageFailed,
	string(SignalStageRetry):    SignalStageRetry,
	string(SignalRouteDecision): SignalRouteDecision,
}

// validStages maps stage strings to their typed constant for validation.
var validStages = map[string]Stage{
	string(StageRefine):    StageRefine,
	string(StageAnalyze):   StageAnalyze,
	string(StageImplement): StageImplement,
	string(StageReview):    StageReview,
	string(StageCompound):  StageCompound,
}

// FormatSignal formats an IRCMessage into an IRC PRIVMSG line.
// All values are sanitized to prevent protocol injection. Returns an error
// if the message has an unknown signal/stage or violates msgid constraints.
func FormatSignal(msg IRCMessage) (string, error) {
	if _, ok := validSignals[string(msg.Signal)]; !ok {
		return "", fmt.Errorf("format signal: unknown signal %q", msg.Signal)
	}
	if _, ok := validStages[string(msg.Stage)]; !ok {
		return "", fmt.Errorf("format signal: unknown stage %q", msg.Stage)
	}
	if msg.RunID == "" || msg.TicketID == "" {
		return "", fmt.Errorf("format signal: run and ticket are required")
	}

	// Enforce msgid constraints.
	switch msg.Signal {
	case SignalStageStarted, SignalStageRetry:
		if msg.MessageID != "" {
			return "", fmt.Errorf("format signal: msgid must be empty for %q", msg.Signal)
		}
	case SignalStageComplete, SignalStageFailed, SignalRouteDecision:
		if msg.MessageID == "" {
			return "", fmt.Errorf("format signal: msgid required for %q", msg.Signal)
		}
	}

	parts := []string{
		ircPrefix + string(msg.Signal),
		"run=" + sanitize(msg.RunID),
		"ticket=" + sanitize(msg.TicketID),
		"stage=" + sanitize(string(msg.Stage)),
	}
	if msg.MessageID != "" {
		parts = append(parts, "msgid="+sanitize(msg.MessageID))
	}
	return strings.Join(parts, " "), nil
}

// ParseSignal parses an IRC PRIVMSG line into an IRCMessage.
// The input must be a single line with no CR/LF characters.
func ParseSignal(raw string) (IRCMessage, error) {
	if strings.ContainsAny(raw, "\r\n") {
		return IRCMessage{}, fmt.Errorf("parse signal: input contains CR/LF")
	}
	if !strings.HasPrefix(raw, ircPrefix) {
		return IRCMessage{}, fmt.Errorf("parse signal: missing prefix %q", ircPrefix)
	}

	body := strings.TrimPrefix(raw, ircPrefix)
	fields := strings.Fields(body)
	if len(fields) < 1 {
		return IRCMessage{}, fmt.Errorf("parse signal: empty body")
	}

	sig, ok := validSignals[fields[0]]
	if !ok {
		return IRCMessage{}, fmt.Errorf("parse signal: unknown signal %q", fields[0])
	}

	msg := IRCMessage{Signal: sig}
	for _, field := range fields[1:] {
		k, v, ok := strings.Cut(field, "=")
		if !ok {
			continue
		}
		switch k {
		case "run":
			msg.RunID = v
		case "ticket":
			msg.TicketID = v
		case "stage":
			s, ok := validStages[v]
			if !ok {
				return IRCMessage{}, fmt.Errorf("parse signal: unknown stage %q", v)
			}
			msg.Stage = s
		case "msgid":
			msg.MessageID = v
		}
	}

	if msg.RunID == "" {
		return IRCMessage{}, fmt.Errorf("parse signal: missing required field 'run'")
	}
	if msg.TicketID == "" {
		return IRCMessage{}, fmt.Errorf("parse signal: missing required field 'ticket'")
	}
	if msg.Stage == "" {
		return IRCMessage{}, fmt.Errorf("parse signal: missing required field 'stage'")
	}

	// Enforce msgid requirements per signal type.
	switch msg.Signal {
	case SignalStageStarted, SignalStageRetry:
		if msg.MessageID != "" {
			return IRCMessage{}, fmt.Errorf("parse signal: field 'msgid' must be empty for signal %q", msg.Signal)
		}
	case SignalStageComplete, SignalStageFailed, SignalRouteDecision:
		if msg.MessageID == "" {
			return IRCMessage{}, fmt.Errorf("parse signal: missing required field 'msgid' for signal %q", msg.Signal)
		}
	}

	return msg, nil
}
