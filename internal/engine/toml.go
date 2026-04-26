package engine

import (
	"bytes"
	"fmt"
	"math"
	"time"

	toml "github.com/pelletier/go-toml/v2"
)

// stringOrStrings holds a field that can be either a single string or an array
// of strings in TOML. Both `on_success = "analyze"` and
// `on_success = ["analyze", "refine"]` decode into the same Go type.
type stringOrStrings []string

// durationString wraps time.Duration for TOML fields written as human-readable
// duration strings like "30m" or "2h15m".
type durationString time.Duration

// pipelineTOML is the top-level structure of a .honeycomb/pipeline.toml file.
type pipelineTOML struct {
	Pipeline pipelineSection      `toml:"pipeline"`
	Defaults defaultsSection      `toml:"defaults"`
	Capture  captureSection       `toml:"capture"`
	Stages   map[string]stageTOML `toml:"stages"`
}

// captureSection provides configuration for capturing artifacts. Used
// both as the top-level `[capture]` table (where Verbose's zero value
// means "off") and nested under a stage as `[stages.<name>.capture]`.
type captureSection struct {
	Verbose bool `toml:"verbose"`
}

// stageCaptureOverride is the per-stage form of [capture]. Fields are
// pointers so that `capture.verbose` being unset inherits from the
// top-level `[capture]` while an explicit `false` opts the stage out
// of a globally-enabled verbose default.
type stageCaptureOverride struct {
	Verbose *bool `toml:"verbose"`
}

// pipelineSection identifies the pipeline and its entry point.
type pipelineSection struct {
	Name        string `toml:"name"`
	Description string `toml:"description"`
	Entry       string `toml:"entry"`
}

// defaultsSection provides fallback values inherited by all stages.
type defaultsSection struct {
	Timeout     durationString `toml:"timeout"`
	MaxRetries  int            `toml:"max_retries"`
	Runner      string         `toml:"runner"`
	Model       string         `toml:"model"`
	Endpoint    string         `toml:"endpoint"`
	WorktreeTTL durationString `toml:"worktree_ttl"`
}

// stageTOML describes one stage of the pipeline.
type stageTOML struct {
	Description string   `toml:"description"`
	Prompt      string   `toml:"prompt"`
	Runner      string   `toml:"runner"`
	Model       string   `toml:"model"`
	Endpoint    string   `toml:"endpoint"`
	Command     string   `toml:"command"`
	Args        []string `toml:"args"`
	// Kind classifies the stage as "agent" (the historical default that
	// runs an agent process) or "observation" (broker advances on a
	// BrokerEvent without launching a process). Empty resolves to "agent"
	// in protocol.ParseStageKind so pipelines authored before this field
	// existed keep behaving identically. Unknown values are rejected at
	// parse time.
	Kind string `toml:"kind"`
	// Event names the substrate-level lifecycle event whose arrival
	// completes a kind=observation stage. Required when kind="observation"
	// and rejected for kind="agent". The accepted names match
	// protocol.ObservationEvent (e.g. "pr_opened", "pr_merged",
	// "run_complete"); any other value fails at parse time.
	Event     string            `toml:"event"`
	OnSuccess stringOrStrings   `toml:"on_success"`
	OnFailure stringOrStrings   `toml:"on_failure"`
	Routing   []routingTOML     `toml:"routing"`
	ExitCodes map[string]string `toml:"exit_codes"`
	// Gates is the resolved sequence of review gates for this stage. A stage
	// may declare zero, one (via a single [stages.<name>.gate] table), or
	// multiple (via [[stages.<name>.gate]] array-of-tables) gates. Gates run
	// serially in declaration order — each must be approved before the next
	// dispatches, and any rejection triggers the stage's normal routing rules.
	Gates []gateTOML
	// Worktree is a pointer so callers can distinguish "unset" (nil, resolves
	// to the default of true) from an explicit opt-out (*false).
	Worktree *bool `toml:"worktree"`
	// Capture is the per-stage [capture] table (nested). Mirrors the
	// top-level `[capture]` namespace so `capture.verbose` means the same
	// thing in both scopes. Nil means "inherit top-level"; a non-nil
	// Capture with Verbose=nil is also "inherit"; a non-nil Capture with
	// Verbose non-nil is an explicit override.
	Capture *stageCaptureOverride `toml:"capture"`
	// Knowledge is the per-stage [knowledge] table controlling prior-art
	// injection. Nil means "inherit pipeline defaults" (see
	// defaultStageKnowledge in engine.go); non-nil fields override the
	// defaults field-by-field via the pointer semantics on knowledgeTOML.
	Knowledge  *knowledgeTOML `toml:"knowledge"`
	Timeout    durationString `toml:"timeout"`
	MaxRetries *int           `toml:"max_retries"`
}

// knowledgeTOML describes the per-stage prior-art injection controls.
// Pointer fields distinguish "unset" (inherit the built-in default) from
// explicit opt-in or opt-out. `types` is nil when the key is omitted so the
// default types for the stage apply; an explicit empty array (`types = []`)
// means "all knowledge types".
type knowledgeTOML struct {
	Enabled *bool    `toml:"enabled"`
	Types   []string `toml:"types"`
	Limit   *int     `toml:"limit"`
	// Method is the retrieval strategy: "recency" (default) walks the
	// knowledge newsgroup newest-first; "semantic" embeds the ticket
	// body and queries the vector store for the top-k similar articles.
	// Empty string preserves the legacy recency behaviour. Unknown
	// values are rejected at parse time so a typo doesn't silently
	// disable injection.
	Method string `toml:"method"`
	// typesSet is true when the TOML explicitly supplied a `types` key
	// (including an empty array). Without this flag we can't distinguish
	// "author deliberately asked for all types" from "author omitted the
	// key and wants the default list". Populated by decodeKnowledge.
	typesSet bool
}

// gateTOML describes an optional review gate attached to a stage.
type gateTOML struct {
	Mode        string `toml:"mode"`
	Prompt      string `toml:"prompt"`
	Description string `toml:"description"`
	Runner      string `toml:"runner"`
	Model       string `toml:"model"`
	Endpoint    string `toml:"endpoint"`
}

// routingTOML is a conditional transition rule evaluated by the workflow engine
// before falling back to on_success/on_failure.
type routingTOML struct {
	Condition string `toml:"condition"`
	Target    string `toml:"target"`
	Reason    string `toml:"reason"`
}

// Shadow types for initial TOML decoding. go-toml/v2 cannot directly decode a
// field that may be either a string or an array of strings, so we decode into
// interface{} first and convert afterward.

type shadowDefaults struct {
	Timeout     string `toml:"timeout"`
	MaxRetries  int    `toml:"max_retries"`
	Runner      string `toml:"runner"`
	Model       string `toml:"model"`
	Endpoint    string `toml:"endpoint"`
	WorktreeTTL string `toml:"worktree_ttl"`
}

type shadowStage struct {
	Description string            `toml:"description"`
	Prompt      string            `toml:"prompt"`
	Runner      string            `toml:"runner"`
	Model       string            `toml:"model"`
	Endpoint    string            `toml:"endpoint"`
	Command     string            `toml:"command"`
	Args        []string          `toml:"args"`
	Kind        string            `toml:"kind"`
	Event       string            `toml:"event"`
	OnSuccess   interface{}       `toml:"on_success"`
	OnFailure   interface{}       `toml:"on_failure"`
	Routing     []routingTOML     `toml:"routing"`
	ExitCodes   map[string]string `toml:"exit_codes"`
	// Gate accepts either a single inline table ([stages.X.gate]) or an
	// array of tables ([[stages.X.gate]]). go-toml/v2 decodes the former
	// as map[string]interface{} and the latter as []map[string]interface{};
	// decodeGates normalises both shapes.
	Gate interface{} `toml:"gate"`
	// Knowledge is decoded as interface{} so we can detect whether the
	// `types` key was present in the TOML (vs. omitted). go-toml/v2
	// decodes the table as map[string]interface{}; decodeKnowledge
	// normalises it into a typed knowledgeTOML.
	Knowledge  interface{}           `toml:"knowledge"`
	Worktree   *bool                 `toml:"worktree"`
	Capture    *stageCaptureOverride `toml:"capture"`
	Timeout    string                `toml:"timeout"`
	MaxRetries *int                  `toml:"max_retries"`
}

type shadowPipeline struct {
	Pipeline pipelineSection        `toml:"pipeline"`
	Defaults shadowDefaults         `toml:"defaults"`
	Capture  captureSection         `toml:"capture"`
	Stages   map[string]shadowStage `toml:"stages"`
}

// parsePipelineFile decodes raw TOML bytes into a pipelineTOML. It uses a
// shadow struct to handle string-or-array fields and duration strings, then
// converts into the final typed representation.
func parsePipelineFile(data []byte) (*pipelineTOML, error) {
	var shadow shadowPipeline
	if err := toml.NewDecoder(bytes.NewReader(data)).Decode(&shadow); err != nil {
		return nil, fmt.Errorf("decode pipeline TOML: %w", err)
	}

	// Convert defaults timeout.
	defaultsTimeout, err := parseDuration(shadow.Defaults.Timeout)
	if err != nil {
		return nil, fmt.Errorf("defaults.timeout: %w", err)
	}

	// Convert defaults worktree_ttl.
	defaultsWorktreeTTL, err := parseDuration(shadow.Defaults.WorktreeTTL)
	if err != nil {
		return nil, fmt.Errorf("defaults.worktree_ttl: %w", err)
	}

	result := &pipelineTOML{
		Pipeline: shadow.Pipeline,
		Defaults: defaultsSection{
			Timeout:     defaultsTimeout,
			MaxRetries:  shadow.Defaults.MaxRetries,
			Runner:      shadow.Defaults.Runner,
			Model:       shadow.Defaults.Model,
			Endpoint:    shadow.Defaults.Endpoint,
			WorktreeTTL: defaultsWorktreeTTL,
		},
		Capture: shadow.Capture,
		Stages:  make(map[string]stageTOML, len(shadow.Stages)),
	}

	for name, ss := range shadow.Stages {
		onSuccess, err := decodeStringOrStrings(ss.OnSuccess)
		if err != nil {
			return nil, fmt.Errorf("stages.%s.on_success: %w", name, err)
		}

		onFailure, err := decodeStringOrStrings(ss.OnFailure)
		if err != nil {
			return nil, fmt.Errorf("stages.%s.on_failure: %w", name, err)
		}

		stageTimeout, err := parseDuration(ss.Timeout)
		if err != nil {
			return nil, fmt.Errorf("stages.%s.timeout: %w", name, err)
		}

		gates, err := decodeGates(ss.Gate)
		if err != nil {
			return nil, fmt.Errorf("stages.%s.gate: %w", name, err)
		}

		knowledge, err := decodeKnowledge(ss.Knowledge)
		if err != nil {
			return nil, fmt.Errorf("stages.%s.knowledge: %w", name, err)
		}

		result.Stages[name] = stageTOML{
			Description: ss.Description,
			Prompt:      ss.Prompt,
			Runner:      ss.Runner,
			Model:       ss.Model,
			Endpoint:    ss.Endpoint,
			Command:     ss.Command,
			Args:        ss.Args,
			Kind:        ss.Kind,
			Event:       ss.Event,
			OnSuccess:   onSuccess,
			OnFailure:   onFailure,
			Routing:     ss.Routing,
			ExitCodes:   ss.ExitCodes,
			Gates:       gates,
			Knowledge:   knowledge,
			Worktree:    ss.Worktree,
			Capture:     ss.Capture,
			Timeout:     stageTimeout,
			MaxRetries:  ss.MaxRetries,
		}
	}

	return result, nil
}

// decodeStringOrStrings converts an interface{} that is either nil, a string,
// or a []interface{} of strings into a stringOrStrings slice.
func decodeStringOrStrings(v interface{}) (stringOrStrings, error) {
	switch val := v.(type) {
	case nil:
		return nil, nil
	case string:
		return stringOrStrings{val}, nil
	case []interface{}:
		result := make(stringOrStrings, 0, len(val))
		for i, elem := range val {
			s, ok := elem.(string)
			if !ok {
				return nil, fmt.Errorf("element %d: expected string, got %T", i, elem)
			}
			result = append(result, s)
		}
		return result, nil
	default:
		return nil, fmt.Errorf("expected string or array, got %T", v)
	}
}

// decodeGates normalises the `gate` field into a slice of gateTOML entries.
// The TOML can be written in three shapes:
//   - omitted entirely   → returns nil
//   - single inline table ([stages.X.gate])   → one-element slice
//   - array of tables ([[stages.X.gate]])     → slice in declaration order
//
// go-toml/v2 decodes a single table into map[string]interface{} and an
// array-of-tables into either []map[string]interface{} or []interface{} of
// maps. decodeGates converts each decoded map into a strongly-typed gateTOML
// by delegating the field extraction and validation to gateFromMap.
func decodeGates(v interface{}) ([]gateTOML, error) {
	switch val := v.(type) {
	case nil:
		return nil, nil
	case map[string]interface{}:
		g, err := gateFromMap(val)
		if err != nil {
			return nil, err
		}
		return []gateTOML{g}, nil
	case []map[string]interface{}:
		gates := make([]gateTOML, 0, len(val))
		for i, m := range val {
			g, err := gateFromMap(m)
			if err != nil {
				return nil, fmt.Errorf("gate[%d]: %w", i, err)
			}
			gates = append(gates, g)
		}
		return gates, nil
	case []interface{}:
		// Some decoders represent array-of-tables as []interface{} of maps.
		gates := make([]gateTOML, 0, len(val))
		for i, elem := range val {
			m, ok := elem.(map[string]interface{})
			if !ok {
				return nil, fmt.Errorf("gate[%d]: expected table, got %T", i, elem)
			}
			g, err := gateFromMap(m)
			if err != nil {
				return nil, fmt.Errorf("gate[%d]: %w", i, err)
			}
			gates = append(gates, g)
		}
		return gates, nil
	default:
		return nil, fmt.Errorf("expected table or array of tables, got %T", v)
	}
}

// gateFromMap converts an untyped table (as produced by go-toml/v2 when
// decoding into interface{}) into a typed gateTOML. Validation is strict:
// non-string values and unknown keys return an error. Catching typos like
// `mdoe` at parse time beats silently dropping them and debugging why the
// gate didn't behave as written.
func gateFromMap(m map[string]interface{}) (gateTOML, error) {
	var g gateTOML
	for k, v := range m {
		s, ok := v.(string)
		if !ok {
			return gateTOML{}, fmt.Errorf("%q: expected string, got %T", k, v)
		}
		switch k {
		case "mode":
			g.Mode = s
		case "prompt":
			g.Prompt = s
		case "description":
			g.Description = s
		case "runner":
			g.Runner = s
		case "model":
			g.Model = s
		case "endpoint":
			g.Endpoint = s
		default:
			return gateTOML{}, fmt.Errorf("unknown gate field %q", k)
		}
	}
	return g, nil
}

// decodeKnowledge normalises the `knowledge` field into a *knowledgeTOML.
// A nil input (key omitted from TOML) returns (nil, nil) so callers know to
// fall back to the per-stage defaults in convertPipeline. A present-but-empty
// table returns a non-nil struct with all fields unset, which still signals
// "inherit defaults" field-by-field via the pointer semantics.
//
// Validation is strict: unknown keys and wrong-typed values return an error
// so a typo like `enbaled = true` surfaces at parse time instead of being
// silently dropped.
func decodeKnowledge(v interface{}) (*knowledgeTOML, error) {
	if v == nil {
		return nil, nil
	}
	m, ok := v.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("expected table, got %T", v)
	}
	k := &knowledgeTOML{}
	for key, val := range m {
		switch key {
		case "enabled":
			b, ok := val.(bool)
			if !ok {
				return nil, fmt.Errorf("enabled: expected bool, got %T", val)
			}
			k.Enabled = &b
		case "limit":
			// go-toml/v2 decodes TOML integers as int64 when the target
			// is interface{}. Accept both int and int64 to be robust to
			// small version differences, but validate bounds before
			// narrowing: a naked int64→int cast wraps silently on
			// 32-bit platforms, and a negative limit would produce
			// surprising downstream behaviour (fetchPriorArt already
			// short-circuits on limit <= 0, so negatives are caller
			// error rather than "inject zero articles").
			var n64 int64
			switch typed := val.(type) {
			case int64:
				n64 = typed
			case int:
				n64 = int64(typed)
			default:
				return nil, fmt.Errorf("limit: expected integer, got %T", val)
			}
			if n64 < 0 {
				return nil, fmt.Errorf("limit: negative value %d not allowed", n64)
			}
			if n64 > int64(math.MaxInt) {
				return nil, fmt.Errorf("limit: value %d exceeds platform int range", n64)
			}
			n := int(n64)
			k.Limit = &n
		case "types":
			arr, ok := val.([]interface{})
			if !ok {
				return nil, fmt.Errorf("types: expected array, got %T", val)
			}
			types := make([]string, 0, len(arr))
			for i, elem := range arr {
				s, ok := elem.(string)
				if !ok {
					return nil, fmt.Errorf("types[%d]: expected string, got %T", i, elem)
				}
				types = append(types, s)
			}
			k.Types = types
			k.typesSet = true
		case "method":
			s, ok := val.(string)
			if !ok {
				return nil, fmt.Errorf("method: expected string, got %T", val)
			}
			// Reject unknown values at parse time so a typo doesn't
			// silently fall through to the default recency path. The
			// empty string is "inherit"; both canonical lowercase
			// tokens are accepted.
			switch s {
			case "", "recency", "semantic":
				k.Method = s
			default:
				return nil, fmt.Errorf("method: unknown value %q (want \"\", \"recency\", or \"semantic\")", s)
			}
		default:
			return nil, fmt.Errorf("unknown knowledge field %q", key)
		}
	}
	return k, nil
}

// parseDuration converts a duration string like "30m" into a durationString.
// An empty string returns zero (no timeout configured).
func parseDuration(s string) (durationString, error) {
	if s == "" {
		return durationString(0), nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("parse duration %q: %w", s, err)
	}
	return durationString(d), nil
}
