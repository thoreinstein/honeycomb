// Package server implements a minimal RFC 3977/RFC 1036 NNTP server.
// It replaces the external leafnode binary for local Honeycomb
// pipeline coordination. The on-disk spool layout reuses leafnode's
// group-directory convention — one directory per newsgroup with
// numbered article files — so operators can inspect articles with
// familiar tooling.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
)

// Spool describes the on-disk layout of the article store. It owns
// path construction; nothing above it should be computing spool paths
// directly. All methods are safe to call concurrently unless noted.
type Spool struct {
	Root string // e.g. ~/.honeycomb/leafnode/spool — kept for leafnode compatibility.
}

// groupDir returns the spool directory for a newsgroup. Dots become
// path separators: "honeycomb.foo.bar" -> "honeycomb/foo/bar".
func (s *Spool) groupDir(group string) string {
	return filepath.Join(s.Root, filepath.FromSlash(dotToSlash(group)))
}

// articlePath returns the path to the numbered article file in a group.
func (s *Spool) articlePath(group string, seq int) string {
	return filepath.Join(s.groupDir(group), strconv.Itoa(seq))
}

// EnsureGroup creates the group spool directory if it doesn't exist.
func (s *Spool) EnsureGroup(group string) error {
	dir := s.groupDir(group)
	if err := os.MkdirAll(dir, 0770); err != nil {
		return fmt.Errorf("ensure group %s: %w", group, err)
	}
	return nil
}

// WriteArticle stores raw article bytes at the given group+seq path.
// The caller is responsible for sequence-number allocation; Spool only
// owns the filesystem side. The write is atomic (temp + rename) so a
// crash mid-write can't leave a partial article that the indexer would
// later misread.
//
// Deprecated: use CreateTempArticle and LinkArticle to move slow disk
// I/O outside the global server lock.
func (s *Spool) WriteArticle(group string, seq int, raw []byte) error {
	if err := s.EnsureGroup(group); err != nil {
		return err
	}
	dst := s.articlePath(group, seq)
	tmp, err := os.CreateTemp(s.groupDir(group), ".article-*")
	if err != nil {
		return fmt.Errorf("write article: create temp: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()        //nolint:errcheck
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("write article: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("write article: close temp: %w", err)
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("write article: rename: %w", err)
	}
	return nil
}

// CreateTempArticle writes raw article bytes to a temporary file in the
// spool's temp.files staging directory. Returns the path os.CreateTemp
// reports — absolute when s.Root is absolute, relative when it isn't.
// Callers are responsible for removing the file when done.
//
// MkdirAll on the staging dir is defensive: Server.Start creates it on
// boot, but this is part of the public Spool API and may be called
// before Start, or after a runtime cleanup that removed it.
func (s *Spool) CreateTempArticle(raw []byte) (string, error) {
	dir := filepath.Join(s.Root, "temp.files")
	if err := os.MkdirAll(dir, 0770); err != nil {
		return "", fmt.Errorf("create temp article: ensure temp dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, "art-*")
	if err != nil {
		return "", fmt.Errorf("create temp article: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()        //nolint:errcheck
		os.Remove(tmpPath) //nolint:errcheck
		return "", fmt.Errorf("create temp article: write: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath) //nolint:errcheck
		return "", fmt.Errorf("create temp article: close: %w", err)
	}
	return tmpPath, nil
}

// LinkArticle creates a hard link from src to the group+seq article
// path. The caller is responsible for ensuring the group directory
// already exists — storeArticleMulti does this in its Phase 0 before
// taking the lock so Phase 2 (link + rename) is purely atomic
// filesystem ops with no MkdirAll syscalls under the critical section.
//
// When the spool root and the group directory live on different
// filesystems (e.g. an operator has mounted a separate volume under
// the spool), os.Link fails with EXDEV. We fall back to an atomic copy
// (temp+rename within the group dir) so Approach C still produces a
// consistent article on disk — just at the cost of an extra read+write
// in the rare cross-filesystem case.
func (s *Spool) LinkArticle(src, group string, seq int) error {
	dst := s.articlePath(group, seq)
	err := os.Link(src, dst)
	if err == nil {
		return nil
	}
	if !isCrossDeviceError(err) {
		return fmt.Errorf("link article %s -> %s: %w", src, dst, err)
	}
	if copyErr := copyFileAtomic(src, dst); copyErr != nil {
		return fmt.Errorf("link article %s -> %s (cross-device copy fallback): %w", src, dst, copyErr)
	}
	return nil
}

// RenameArticle moves src to the group+seq article path. As with
// LinkArticle, the caller owns group-directory existence. Falls back
// to copy+remove if the rename crosses a filesystem boundary — see
// LinkArticle for the rationale.
func (s *Spool) RenameArticle(src, group string, seq int) error {
	dst := s.articlePath(group, seq)
	err := os.Rename(src, dst)
	if err == nil {
		return nil
	}
	if !isCrossDeviceError(err) {
		return fmt.Errorf("rename article %s -> %s: %w", src, dst, err)
	}
	if copyErr := copyFileAtomic(src, dst); copyErr != nil {
		return fmt.Errorf("rename article %s -> %s (cross-device copy fallback): %w", src, dst, copyErr)
	}
	// Copy succeeded; remove the source so the caller's deferred
	// cleanup has nothing to do. A remove failure is non-fatal — the
	// article is at dst and the stray temp file will be cleaned up by
	// the caller's os.Remove(tmpPath) deferral.
	_ = os.Remove(src)
	return nil
}

// copyFileAtomic writes src's contents to dst via a sibling temp file
// and an atomic rename, matching the durability shape of WriteArticle
// so a crash mid-copy can't leave a partial article at dst.
func copyFileAtomic(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("open src: %w", err)
	}
	defer in.Close() //nolint:errcheck

	tmp, err := os.CreateTemp(filepath.Dir(dst), ".article-copy-*")
	if err != nil {
		return fmt.Errorf("create temp: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := io.Copy(tmp, in); err != nil {
		tmp.Close()        //nolint:errcheck
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("copy bytes: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("close temp: %w", err)
	}
	if err := renameReplacingExisting(tmpPath, dst); err != nil {
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("rename into place: %w", err)
	}
	return nil
}

// renameReplacingExisting renames src to dst with overwrite semantics
// across platforms. POSIX os.Rename already replaces an existing dst,
// but Windows fails with ERROR_ALREADY_EXISTS. To preserve
// copyFileAtomic's documented overwrite contract on every platform,
// we attempt the direct rename first; on failure, we check whether
// dst already exists and, if so, remove it and retry once.
//
// There's a brief TOCTOU window between the Stat and the Remove where
// another process could create or delete dst. In Honeycomb's spool
// the only writer is this server process and dst paths are
// per-(group,seq) slots that nothing else allocates, so the window
// is theoretical. If a different topology is ever introduced this
// helper would need to be re-evaluated.
func renameReplacingExisting(src, dst string) error {
	err := os.Rename(src, dst)
	if err == nil {
		return nil
	}
	if _, statErr := os.Stat(dst); statErr != nil {
		if os.IsNotExist(statErr) {
			// Rename failed for some reason other than existing dst —
			// surface the original error.
			return err
		}
		return statErr
	}
	if removeErr := os.Remove(dst); removeErr != nil {
		return removeErr
	}
	return os.Rename(src, dst)
}

// isCrossDeviceError reports whether err signals a filesystem-boundary
// crossing that os.Link / os.Rename refuses to span. syscall.EXDEV is
// the POSIX signal; on Windows the distinction doesn't apply the same
// way, but returning false there is safe — the non-cross-device error
// path still surfaces the underlying failure to the caller.
func isCrossDeviceError(err error) bool {
	return errors.Is(err, syscall.EXDEV)
}

// ReadArticle reads the raw article bytes for a group+seq path.
func (s *Spool) ReadArticle(group string, seq int) ([]byte, error) {
	data, err := os.ReadFile(s.articlePath(group, seq))
	if err != nil {
		return nil, fmt.Errorf("read article %s/%d: %w", group, seq, err)
	}
	return data, nil
}

// RemoveArticle deletes the numbered article file for a group+seq.
// Used by the cross-post store path to roll back partially-written
// articles when a later copy fails. Missing files are not an error —
// rollback must be idempotent because the write/rename sequence may
// have failed before anything landed on disk.
func (s *Spool) RemoveArticle(group string, seq int) error {
	path := s.articlePath(group, seq)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove article %s/%d: %w", group, seq, err)
	}
	return nil
}

// ListGroupArticles returns all numbered article file names in a group
// directory, sorted ascending. Non-numeric entries (hidden temp files,
// leafnode bookkeeping) are ignored so a stray file doesn't break the
// indexer.
func (s *Spool) ListGroupArticles(group string) ([]int, error) {
	entries, err := os.ReadDir(s.groupDir(group))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("list %s: %w", group, err)
	}
	var seqs []int
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		n, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		seqs = append(seqs, n)
	}
	sort.Ints(seqs)
	return seqs, nil
}

// ExtractMessageID pulls the Message-ID header value from raw article
// bytes without parsing the entire article. Returns an empty string if
// the header is missing or malformed.
//
// The indexer uses this on startup to build the msgid→path map; we don't
// want to pay for a full protocol.ParseArticle per file.
func ExtractMessageID(raw []byte) string {
	return ExtractHeader(raw, "Message-ID")
}

// ExtractHeader returns the trimmed value of the named header from raw
// article bytes, or "" if the header is absent. Used by the indexer and
// by XHDR to avoid a full article parse.
func ExtractHeader(raw []byte, name string) string {
	r := bufio.NewReader(strings.NewReader(string(raw)))
	for {
		line, err := r.ReadString('\n')
		if line == "" && err != nil {
			return ""
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			return "" // headers ended
		}
		hname, hvalue, ok := strings.Cut(line, ":")
		if !ok {
			if err != nil {
				return ""
			}
			continue
		}
		if strings.EqualFold(strings.TrimSpace(hname), name) {
			return strings.TrimSpace(hvalue)
		}
		if err != nil {
			return ""
		}
	}
}

// dotToSlash converts dotted newsgroup names to slash-separated paths.
// Exported for tests and the substrate-level compatibility helpers.
func dotToSlash(group string) string {
	return strings.ReplaceAll(group, ".", "/")
}

// validateNewsgroupName rejects names that aren't in canonical dotted
// form. A newsgroup name is treated as an identifier; callers map it
// onto a spool path by replacing "." with "/". Without this check, a
// client could POST to "foo/bar" and land the article in the same
// directory as the legitimate dotted group "foo.bar" — after restart,
// reindex would rediscover it as "foo.bar" and article identity would
// silently change. We also reject names that could escape the spool
// root (e.g. "..", leading dots, absolute paths).
//
// The accepted charset matches RFC 5536 §3.1.4 (a-z, A-Z, 0-9, "+",
// "-", "_") plus requires each dot-separated component to be
// non-empty. This is strict enough to keep every name round-trippable
// between dotted form and filesystem path without aliasing.
func validateNewsgroupName(name string) error {
	if name == "" {
		return fmt.Errorf("empty newsgroup name")
	}
	for comp := range strings.SplitSeq(name, ".") {
		if comp == "" {
			return fmt.Errorf("newsgroup name has empty component: %q", name)
		}
		for _, r := range comp {
			switch {
			case r >= 'a' && r <= 'z',
				r >= 'A' && r <= 'Z',
				r >= '0' && r <= '9',
				r == '-', r == '_', r == '+':
				// allowed
			default:
				return fmt.Errorf("invalid character %q in newsgroup name %q", r, name)
			}
		}
	}
	return nil
}
