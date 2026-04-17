package engine

import (
	"bytes"
	"fmt"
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
	Stages   map[string]stageTOML `toml:"stages"`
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
	Description string            `toml:"description"`
	Prompt      string            `toml:"prompt"`
	Runner      string            `toml:"runner"`
	Model       string            `toml:"model"`
	Endpoint    string            `toml:"endpoint"`
	Command     string            `toml:"command"`
	Args        []string          `toml:"args"`
	OnSuccess   stringOrStrings   `toml:"on_success"`
	OnFailure   stringOrStrings   `toml:"on_failure"`
	Routing     []routingTOML     `toml:"routing"`
	ExitCodes   map[string]string `toml:"exit_codes"`
	Gate        *gateTOML         `toml:"gate"`
	// Worktree is a pointer so callers can distinguish "unset" (nil, resolves
	// to the default of true) from an explicit opt-out (*false).
	Worktree   *bool          `toml:"worktree"`
	Timeout    durationString `toml:"timeout"`
	MaxRetries *int           `toml:"max_retries"`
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
	OnSuccess   interface{}       `toml:"on_success"`
	OnFailure   interface{}       `toml:"on_failure"`
	Routing     []routingTOML     `toml:"routing"`
	ExitCodes   map[string]string `toml:"exit_codes"`
	Gate        *gateTOML         `toml:"gate"`
	Worktree    *bool             `toml:"worktree"`
	Timeout     string            `toml:"timeout"`
	MaxRetries  *int              `toml:"max_retries"`
}

type shadowPipeline struct {
	Pipeline pipelineSection        `toml:"pipeline"`
	Defaults shadowDefaults         `toml:"defaults"`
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
		Stages: make(map[string]stageTOML, len(shadow.Stages)),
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

		result.Stages[name] = stageTOML{
			Description: ss.Description,
			Prompt:      ss.Prompt,
			Runner:      ss.Runner,
			Model:       ss.Model,
			Endpoint:    ss.Endpoint,
			Command:     ss.Command,
			Args:        ss.Args,
			OnSuccess:   onSuccess,
			OnFailure:   onFailure,
			Routing:     ss.Routing,
			ExitCodes:   ss.ExitCodes,
			Gate:        ss.Gate,
			Worktree:    ss.Worktree,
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
