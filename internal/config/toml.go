package config

import (
	"errors"
	"fmt"
	"os"

	toml "github.com/pelletier/go-toml/v2"
)

// tomlConfig is the TOML file shape. Pointer fields distinguish
// "not set" from "set to zero value".
type tomlConfig struct {
	Substrate   *tomlSubstrate   `toml:"substrate"`
	Coordinator *tomlCoordinator `toml:"coordinator"`
}

type tomlSubstrate struct {
	DataDir     *string `toml:"data_dir"`
	IRCPort     *int    `toml:"irc_port"`
	NNTPPort    *int    `toml:"nntp_port"`
	DoltPort    *int    `toml:"dolt_port"`
	NGIRCdBin   *string `toml:"ngircd_bin"`
	LeafnodeBin *string `toml:"leafnode_bin"`
	DoltBin     *string `toml:"dolt_bin"`
}

type tomlCoordinator struct {
	Model            *string `toml:"model"`
	Endpoint         *string `toml:"endpoint"`
	TimeoutSeconds   *int    `toml:"timeout_seconds"`
	SystemPromptPath *string `toml:"system_prompt_path"`
	ChatPromptPath   *string `toml:"chat_prompt_path"`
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
		if s.IRCPort != nil {
			cfg.IRCPort = *s.IRCPort
		}
		if s.NNTPPort != nil {
			cfg.NNTPPort = *s.NNTPPort
		}
		if s.DoltPort != nil {
			cfg.DoltPort = *s.DoltPort
		}
		if s.NGIRCdBin != nil {
			cfg.NGIRCdBin = *s.NGIRCdBin
		}
		if s.LeafnodeBin != nil {
			cfg.LeafnodeBin = *s.LeafnodeBin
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
	}

	return nil
}
