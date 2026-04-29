package config

import (
	"errors"
	"fmt"
	"os"
	"time"

	toml "github.com/pelletier/go-toml/v2"
)

// tomlConfig is the TOML file shape. Pointer fields distinguish
// "not set" from "set to zero value".
type tomlConfig struct {
	Substrate   *tomlSubstrate   `toml:"substrate"`
	Coordinator *tomlCoordinator `toml:"coordinator"`
	GitHub      *tomlGitHub      `toml:"github"`
	PRComments  *tomlPRComments  `toml:"pr_comments"`
	Knowledge   *tomlKnowledge   `toml:"knowledge"`
	Ticket      *tomlTicket      `toml:"ticket"`
}

// tomlTicket backs the [ticket] section of the cascade. Backend is
// the only knob today; the section exists as its own block (rather
// than a top-level key) so future fields like per-backend defaults
// can extend it without renaming.
type tomlTicket struct {
	Backend *string `toml:"backend"`
}

type tomlSubstrate struct {
	DataDir  *string `toml:"data_dir"`
	NNTPPort *int    `toml:"nntp_port"`
	DoltPort *int    `toml:"dolt_port"`
	DoltBin  *string `toml:"dolt_bin"`
}

type tomlCoordinator struct {
	Model                  *string `toml:"model"`
	Endpoint               *string `toml:"endpoint"`
	TimeoutSeconds         *int    `toml:"timeout_seconds"`
	SystemPromptPath       *string `toml:"system_prompt_path"`
	ChatPromptPath         *string `toml:"chat_prompt_path"`
	MaxToolRounds          *int    `toml:"max_tool_rounds"`
	ToolCallTimeoutSeconds *int    `toml:"tool_call_timeout_seconds"`
}

// tomlGitHub backs the [github] section of the cascade. PR polling is
// the only consumer today, but the section is named after the upstream
// service so future GH features (e.g. webhook secrets, App-mode tokens)
// can extend it without renaming.
type tomlGitHub struct {
	PollIntervalSeconds *int `toml:"poll_interval_seconds"`
	JitterSeconds       *int `toml:"jitter_seconds"`
	RateLimitLogEvery   *int `toml:"rate_limit_log_every"`
}

// tomlKnowledge backs the [knowledge] section of the cascade. Names
// stay in TOML's snake_case so the file shape mirrors other sections.
// EmbedderAPIKey / EmbedderAPIKeyHelper enable hosted OpenAI-compatible
// providers without baking a key into the repo: prefer the helper for
// rotating tokens, fall back to the static key for development.
type tomlKnowledge struct {
	EmbedderEndpoint     *string `toml:"embedder_endpoint"`
	EmbedderModel        *string `toml:"embedder_model"`
	EmbedderAPIKey       *string `toml:"embedder_api_key"`
	EmbedderAPIKeyHelper *string `toml:"embedder_api_key_helper"`
	StoreFile            *string `toml:"store_file"`
}

// tomlPRComments backs the [pr_comments] section of the cascade.
// BaselineCutoffWindow is parsed as a Go duration string (e.g. "1h",
// "30m", "0") so an operator can disable the gate with "0" without
// hunting for the right integer encoding. Triager is a free-form
// string the wiring layer maps to a concrete Triager implementation;
// see PRCommentsConfig.Triager for the recognised vocabulary.
type tomlPRComments struct {
	BaselineCutoffWindow *string `toml:"baseline_cutoff_window"`
	Triager              *string `toml:"triager"`
}

// mergeFromTOML reads a TOML file and merges non-nil fields into cfg.
// Returns nil if the file does not exist (silently skipped).
func mergeFromTOML(cfg *Config, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read %s: %w", path, err)
	}

	var tc tomlConfig
	if err := toml.Unmarshal(data, &tc); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}

	if tc.Substrate != nil {
		s := tc.Substrate
		if s.DataDir != nil {
			cfg.DataDir = *s.DataDir
		}
		if s.NNTPPort != nil {
			cfg.NNTPPort = *s.NNTPPort
		}
		if s.DoltPort != nil {
			cfg.DoltPort = *s.DoltPort
		}
		if s.DoltBin != nil {
			cfg.DoltBin = *s.DoltBin
		}
	}

	if tc.Coordinator != nil {
		c := tc.Coordinator
		if c.Model != nil {
			cfg.Coordinator.Model = *c.Model
		}
		if c.Endpoint != nil {
			cfg.Coordinator.Endpoint = *c.Endpoint
		}
		if c.TimeoutSeconds != nil {
			cfg.Coordinator.TimeoutSeconds = *c.TimeoutSeconds
		}
		if c.SystemPromptPath != nil {
			cfg.Coordinator.SystemPromptPath = *c.SystemPromptPath
		}
		if c.ChatPromptPath != nil {
			cfg.Coordinator.ChatPromptPath = *c.ChatPromptPath
		}
		if c.MaxToolRounds != nil {
			cfg.Coordinator.MaxToolRounds = *c.MaxToolRounds
		}
		if c.ToolCallTimeoutSeconds != nil {
			cfg.Coordinator.ToolCallTimeoutSeconds = *c.ToolCallTimeoutSeconds
		}
	}

	if tc.GitHub != nil {
		g := tc.GitHub
		if g.PollIntervalSeconds != nil {
			cfg.GitHub.PollIntervalSeconds = *g.PollIntervalSeconds
		}
		if g.JitterSeconds != nil {
			cfg.GitHub.JitterSeconds = *g.JitterSeconds
		}
		if g.RateLimitLogEvery != nil {
			cfg.GitHub.RateLimitLogEvery = *g.RateLimitLogEvery
		}
	}

	if tc.PRComments != nil {
		p := tc.PRComments
		if p.BaselineCutoffWindow != nil {
			d, err := time.ParseDuration(*p.BaselineCutoffWindow)
			if err != nil {
				return fmt.Errorf("parse %s pr_comments.baseline_cutoff_window: %w", path, err)
			}
			if d < 0 {
				return fmt.Errorf("parse %s pr_comments.baseline_cutoff_window: must be >= 0", path)
			}
			cfg.PRComments.BaselineCutoffWindow = d
		}
		if p.Triager != nil {
			cfg.PRComments.Triager = *p.Triager
		}
	}

	if tc.Ticket != nil {
		if tc.Ticket.Backend != nil {
			cfg.Ticket.Backend = *tc.Ticket.Backend
		}
	}

	if tc.Knowledge != nil {
		k := tc.Knowledge
		if k.EmbedderEndpoint != nil {
			cfg.Knowledge.EmbedderEndpoint = *k.EmbedderEndpoint
		}
		if k.EmbedderModel != nil {
			cfg.Knowledge.EmbedderModel = *k.EmbedderModel
		}
		if k.EmbedderAPIKey != nil {
			cfg.Knowledge.EmbedderAPIKey = *k.EmbedderAPIKey
		}
		if k.EmbedderAPIKeyHelper != nil {
			cfg.Knowledge.EmbedderAPIKeyHelper = *k.EmbedderAPIKeyHelper
		}
		if k.StoreFile != nil {
			cfg.Knowledge.StoreFile = *k.StoreFile
		}
	}

	return nil
}
