package config

import (
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
)

// CoordinatorConfig holds settings for the coordinator LLM.
type CoordinatorConfig struct {
	Model            string
	Endpoint         string
	APIKey           string
	TimeoutSeconds   int
	SystemPromptPath string
	ChatPromptPath   string
}

// Config holds all settings for honeycomb services.
type Config struct {
	DataDir     string // Base directory for runtime data (~/.honeycomb)
	IRCPort     int    // ngircd listen port
	NNTPPort    int    // leafnode listen port
	DoltPort    int    // Dolt SQL server listen port
	User        string // OS username (for ngircd ServerUID)
	Group       string // OS group name (for ngircd ServerGID)
	NGIRCdBin   string // Path to ngircd binary
	LeafnodeBin string // Path to leafnode binary
	DoltBin     string // Path to dolt binary
	Coordinator CoordinatorConfig
}

// EnsureDataDirs creates the runtime data directory tree.
func (c *Config) EnsureDataDirs() error {
	spool := filepath.Join(c.DataDir, "leafnode", "spool")
	dirs := []string{
		c.DataDir,
		filepath.Join(c.DataDir, "leafnode"),
		spool,
		filepath.Join(spool, "failed.postings"),
		filepath.Join(spool, "interesting.groups"),
		filepath.Join(spool, "leaf.node"),
		filepath.Join(spool, "out.going"),
		filepath.Join(spool, "message.id"),
		filepath.Join(c.DataDir, "dolt", "data"),
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0700); err != nil {
			return fmt.Errorf("create dir %s: %w", d, err)
		}
	}

	// Seed groupinfo so leafnode doesn't warn about missing/empty file.
	// Leafnode mmap's this file, so it needs at least a newline.
	groupinfo := filepath.Join(spool, "leaf.node", "groupinfo")
	if _, err := os.Stat(groupinfo); os.IsNotExist(err) {
		if err := os.WriteFile(groupinfo, []byte("\n"), 0600); err != nil {
			return fmt.Errorf("create %s: %w", groupinfo, err)
		}
	}

	return nil
}

type options struct {
	homeDir string
	workDir string
	envFunc func(string) string
}

// Option configures Resolve behavior.
type Option func(*options)

// WithHomeDir overrides the home directory (for testing).
func WithHomeDir(dir string) Option {
	return func(o *options) { o.homeDir = dir }
}

// WithWorkDir overrides the working directory for the parent walk (for testing).
func WithWorkDir(dir string) Option {
	return func(o *options) { o.workDir = dir }
}

// WithEnvFunc overrides os.Getenv (for testing).
func WithEnvFunc(fn func(string) string) Option {
	return func(o *options) { o.envFunc = fn }
}

// Resolve loads config from the cascade: defaults -> user TOML -> repo TOML -> env vars.
// Missing files at any layer are silently skipped.
func Resolve(opts ...Option) (*Config, error) {
	o := &options{envFunc: os.Getenv}
	for _, opt := range opts {
		opt(o)
	}

	home := o.homeDir
	if home == "" {
		var err error
		home, err = os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("resolve home dir: %w", err)
		}
	}

	workDir := o.workDir
	if workDir == "" {
		var err error
		workDir, err = os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("resolve working dir: %w", err)
		}
	}

	// Layer 1: Go defaults.
	u, err := user.Current()
	if err != nil {
		return nil, fmt.Errorf("get current user: %w", err)
	}
	grp, err := user.LookupGroupId(u.Gid)
	if err != nil {
		return nil, fmt.Errorf("lookup group: %w", err)
	}

	cfg := &Config{
		DataDir:  filepath.Join(home, ".honeycomb"),
		IRCPort:  6667,
		NNTPPort: 1119,
		DoltPort: 3307,
		User:     u.Username,
		Group:    grp.Name,
	}
	cfg.Coordinator.TimeoutSeconds = 30

	// Layer 2: User config (~/.config/honeycomb/config.toml).
	userConfigPath := filepath.Join(home, ".config", "honeycomb", "config.toml")
	if err := mergeFromTOML(cfg, userConfigPath); err != nil {
		return nil, fmt.Errorf("user config: %w", err)
	}

	// Layer 3: Repo config (walk parents for .honeycomb/config.toml).
	repoConfigPath := findRepoConfig(workDir)
	if repoConfigPath != "" {
		if err := mergeFromTOML(cfg, repoConfigPath); err != nil {
			return nil, fmt.Errorf("repo config: %w", err)
		}
	}

	// Layer 4: Environment variable overrides.
	if err := applyEnvOverrides(cfg, o.envFunc); err != nil {
		return nil, err
	}

	// Resolve binary paths (env override or PATH lookup).
	if cfg.NGIRCdBin == "" {
		cfg.NGIRCdBin = resolveBin("ngircd", "HONEYCOMB_NGIRCD_BIN", o.envFunc)
	}
	if cfg.LeafnodeBin == "" {
		cfg.LeafnodeBin = resolveBin("leafnode", "HONEYCOMB_LEAFNODE_BIN", o.envFunc)
	}
	if cfg.DoltBin == "" {
		cfg.DoltBin = resolveBin("dolt", "HONEYCOMB_DOLT_BIN", o.envFunc)
	}

	// Validate ports after all layers have merged.
	if err := validatePort("irc_port", cfg.IRCPort); err != nil {
		return nil, err
	}
	if err := validatePort("nntp_port", cfg.NNTPPort); err != nil {
		return nil, err
	}
	if err := validatePort("dolt_port", cfg.DoltPort); err != nil {
		return nil, err
	}

	return cfg, nil
}

func validatePort(name string, port int) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("%s: port %d out of range (1-65535)", name, port)
	}
	return nil
}

func applyEnvOverrides(cfg *Config, getenv func(string) string) error {
	if err := envPort("HONEYCOMB_IRC_PORT", &cfg.IRCPort, getenv); err != nil {
		return err
	}
	if err := envPort("HONEYCOMB_NNTP_PORT", &cfg.NNTPPort, getenv); err != nil {
		return err
	}
	if err := envPort("HONEYCOMB_DOLT_PORT", &cfg.DoltPort, getenv); err != nil {
		return err
	}
	if v := getenv("HONEYCOMB_NGIRCD_BIN"); v != "" {
		cfg.NGIRCdBin = v
	}
	if v := getenv("HONEYCOMB_LEAFNODE_BIN"); v != "" {
		cfg.LeafnodeBin = v
	}
	if v := getenv("HONEYCOMB_DOLT_BIN"); v != "" {
		cfg.DoltBin = v
	}
	if v := getenv("HONEYCOMB_COORDINATOR_API_KEY"); v != "" {
		cfg.Coordinator.APIKey = v
	}
	return nil
}

func envPort(key string, dst *int, getenv func(string) string) error {
	v := getenv(key)
	if v == "" {
		return nil
	}
	port, err := strconv.Atoi(v)
	if err != nil {
		return fmt.Errorf("%s: invalid port %q: %w", key, v, err)
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("%s: port %d out of range (1-65535)", key, port)
	}
	*dst = port
	return nil
}

func resolveBin(name, envVar string, getenv func(string) string) string {
	if v := getenv(envVar); v != "" {
		return v
	}
	if path, err := exec.LookPath(name); err == nil {
		return path
	}
	return ""
}
