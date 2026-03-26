package substrate

import (
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
)

// Config holds all settings for the substrate services.
type Config struct {
	DataDir     string // Base directory for all generated configs and data
	IRCPort     int    // ngircd listen port
	NNTPPort    int    // leafnode listen port
	DoltPort    int    // Dolt SQL server listen port
	User        string // OS username (for ngircd ServerUID)
	Group       string // OS group name (for ngircd ServerGID)
	NGIRCdBin   string // Path to ngircd binary
	LeafnodeBin string // Path to leafnode binary
	DoltBin     string // Path to dolt binary
}

// DefaultConfig returns a Config with sensible defaults. Ports and binary
// paths can be overridden via environment variables.
func DefaultConfig() (Config, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return Config{}, fmt.Errorf("resolve home dir: %w", err)
	}

	u, err := user.Current()
	if err != nil {
		return Config{}, fmt.Errorf("get current user: %w", err)
	}

	grp, err := user.LookupGroupId(u.Gid)
	if err != nil {
		return Config{}, fmt.Errorf("lookup group: %w", err)
	}

	cfg := Config{
		DataDir:  filepath.Join(home, ".honeycomb"),
		IRCPort:  6667,
		NNTPPort: 1119,
		DoltPort: 3307,
		User:     u.Username,
		Group:    grp.Name,
	}

	if err := envPort("HONEYCOMB_IRC_PORT", &cfg.IRCPort); err != nil {
		return Config{}, err
	}
	if err := envPort("HONEYCOMB_NNTP_PORT", &cfg.NNTPPort); err != nil {
		return Config{}, err
	}
	if err := envPort("HONEYCOMB_DOLT_PORT", &cfg.DoltPort); err != nil {
		return Config{}, err
	}

	cfg.NGIRCdBin = resolveBin("ngircd", "HONEYCOMB_NGIRCD_BIN")
	cfg.LeafnodeBin = resolveBin("leafnode", "HONEYCOMB_LEAFNODE_BIN")
	cfg.DoltBin = resolveBin("dolt", "HONEYCOMB_DOLT_BIN")

	return cfg, nil
}

// EnsureDataDirs creates the data directory tree if it doesn't exist.
func (c Config) EnsureDataDirs() error {
	spool := filepath.Join(c.DataDir, "leafnode", "spool")
	dirs := []string{
		c.DataDir,
		filepath.Join(c.DataDir, "leafnode"),
		spool,
		// Leafnode expects these subdirectories in the spool.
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
	return nil
}

// envPort reads an env var as a port number into *dst.
// Returns nil if the env var is unset; error if set but not a valid int.
func envPort(key string, dst *int) error {
	v := os.Getenv(key)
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

// resolveBin finds a binary by name on PATH, with an env var override.
// Returns the resolved path, or empty string if not found (checked at Start time).
func resolveBin(name, envVar string) string {
	if v := os.Getenv(envVar); v != "" {
		return v
	}
	if path, err := exec.LookPath(name); err == nil {
		return path
	}
	return ""
}
