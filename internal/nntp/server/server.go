package server

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrDuplicateMessageID is returned by storeArticleMulti when the
// Message-ID is already present in the in-memory index. The check
// happens under the same lock that commits byMsgID so two concurrent
// POSTs with identical Message-IDs can't both succeed.
var ErrDuplicateMessageID = errors.New("duplicate Message-ID")

// ArticleRef points at a specific article on disk. The embedded NNTP
// server uses one per indexed article so ARTICLE <msgid>, ARTICLE <num>,
// and XHDR can all dispatch through the same lookup.
type ArticleRef struct {
	Group string // primary newsgroup the article belongs to
	Seq   int    // per-group sequence number
}

// groupState tracks the sequence range for a newsgroup. Written under
// Server.mu.
type groupState struct {
	first int            // first article number (1 for a fresh group)
	last  int            // highest article number currently stored
	seqs  map[int]string // seq → Message-ID (for ranged XHDR)
}

// Server is a minimal RFC 3977-style NNTP server backed by a filesystem
// spool. Binary compatibility with the old leafnode layout is preserved
// for the group spool directories; the msgid lookup table is rebuilt in
// memory on startup because leafnode's hashed directory form is an
// implementation detail we don't want to replicate.
type Server struct {
	spool Spool
	addr  string

	// Lifecycle.
	mu       sync.RWMutex
	listener net.Listener
	done     chan struct{}
	stopOnce sync.Once
	stopping bool
	wg       sync.WaitGroup
	// conns tracks every live session connection. Keyed by pointer
	// identity so Stop() can iterate and force-close them, unblocking
	// sessions that are parked in ReadString under the idle deadline.
	// Guarded by mu.
	conns map[net.Conn]struct{}

	// Index state — guarded by mu.
	//
	// LOCKING STRATEGY:
	// A global RWMutex (mu) protects all in-memory index state and
	// monotonic sequence allocation. To avoid head-of-line blocking
	// during filesystem writes, the server uses "Approach C" staged
	// writes: articles are written to a global staging area
	// (temp.files/) outside the lock, and then finalized into their
	// destination groups using fast atomic operations (link/rename)
	// under the write lock. This ensures that slow disk I/O does not
	// serialize readers (ARTICLE/XHDR) against writers (POST).
	groups map[string]*groupState // group name → state
	// byMsgID tracks every (group, seq) copy of a Message-ID. A cross-
	// posted article lives under multiple groups, and clients may select
	// any of them before issuing ARTICLE <msgid> — we need to return the
	// ref that matches the current group so the status line reports the
	// right sequence number. The slice is append-only; len(refs) == 0
	// means "not indexed".
	byMsgID map[string][]ArticleRef

	// Logging sink for slog events.
	logger *slog.Logger
}

// Options configures a Server.
type Options struct {
	// Addr is the TCP listen address (host:port).
	Addr string
	// SpoolRoot is the on-disk root for the article store.
	SpoolRoot string
	// Logger receives slog events; nil falls back to slog.Default().
	Logger *slog.Logger
}

// New constructs a Server. It doesn't perform I/O — call Start to build
// the index and begin accepting connections.
func New(opts Options) *Server {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		spool:   Spool{Root: opts.SpoolRoot},
		addr:    opts.Addr,
		groups:  make(map[string]*groupState),
		byMsgID: make(map[string][]ArticleRef),
		conns:   make(map[net.Conn]struct{}),
		logger:  logger,
	}
}

// Addr returns the effective listen address. After Start, this reflects
// the actual bound port (useful when Addr specifies ":0").
func (s *Server) Addr() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

// SpoolDir returns the spool root directory. Mostly useful for tests
// and for EnsureNewsgroups-style helpers that need a filesystem path.
func (s *Server) SpoolDir() string {
	return s.spool.Root
}

// Start builds the in-memory index from the spool, binds the listener,
// and launches the accept loop. Safe to call once per New(); call Stop
// before reusing the Server for a second Start.
func (s *Server) Start(ctx context.Context) error {
	if err := os.MkdirAll(s.spool.Root, 0770); err != nil {
		return fmt.Errorf("nntp start: ensure spool root: %w", err)
	}
	// Ensure staging area for Approach C staged writes.
	if err := os.MkdirAll(filepath.Join(s.spool.Root, "temp.files"), 0770); err != nil {
		return fmt.Errorf("nntp start: ensure temp dir: %w", err)
	}

	if err := s.reindex(); err != nil {
		return fmt.Errorf("nntp start: index: %w", err)
	}

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("nntp start: listen %s: %w", s.addr, err)
	}

	s.mu.Lock()
	s.listener = ln
	s.done = make(chan struct{})
	s.stopOnce = sync.Once{}
	s.stopping = false
	// Reset the connection set between Start cycles; a previous Stop
	// drained it, but defensive initialisation avoids a nil-map write
	// if the server is reused after a partial shutdown.
	s.conns = make(map[net.Conn]struct{})
	s.mu.Unlock()

	// Capture locally so a concurrent Stop/Start cycle can't race the
	// goroutine onto new fields. Matches the leafnode pattern.
	done := s.done
	go s.acceptLoop(ln, done)

	go func() {
		select {
		case <-ctx.Done():
			s.Stop() //nolint:errcheck
		case <-done:
		}
	}()

	return nil
}

// Stop closes the listener, force-closes every live session
// connection so any goroutine parked in ReadString unblocks, and
// waits for the handler goroutines to drain (with a 5s cap as a
// final safety net). Safe to call multiple times.
func (s *Server) Stop() error {
	s.mu.RLock()
	ln := s.listener
	s.mu.RUnlock()
	if ln == nil {
		return nil
	}

	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopping = true
		done := s.done
		// Snapshot live connections under the lock, then close them
		// after releasing it so a concurrent deregister in a session
		// goroutine can't deadlock on re-acquiring mu.
		liveConns := make([]net.Conn, 0, len(s.conns))
		for c := range s.conns {
			liveConns = append(liveConns, c)
		}
		s.mu.Unlock()
		if done != nil {
			close(done)
		}
		ln.Close() //nolint:errcheck
		// Closing the underlying connection causes any outstanding
		// Read to return net.ErrClosed, which lets the session loop
		// exit promptly instead of sitting on the 5-minute idle
		// deadline.
		for _, c := range liveConns {
			c.Close() //nolint:errcheck
		}
	})

	finished := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(finished)
	}()

	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		// Should be unreachable in normal operation — closing the
		// underlying sockets above unblocks every session. Logged as
		// a warning so we notice if a handler leaks despite the
		// force-close.
		s.logger.Warn("nntp stop: sessions did not drain within 5s")
	}
	return nil
}

// HealthCheck dials the listener and reads the greeting line. Returns
// nil if the greeting starts with 200 or 201 (same contract as the old
// leafnode health check, so the substrate supervisor doesn't need to
// change).
func (s *Server) HealthCheck(ctx context.Context) error {
	addr := s.Addr()
	d := net.Dialer{Timeout: 2 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("nntp health: dial %s: %w", addr, err)
	}
	defer conn.Close() //nolint:errcheck

	if deadline, ok := ctx.Deadline(); ok {
		conn.SetDeadline(deadline) //nolint:errcheck
	} else {
		conn.SetDeadline(time.Now().Add(2 * time.Second)) //nolint:errcheck
	}

	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	if err != nil {
		return fmt.Errorf("nntp health: read greeting: %w", err)
	}
	greeting := string(buf[:n])
	if len(greeting) < 3 || (greeting[:3] != "200" && greeting[:3] != "201") {
		return fmt.Errorf("nntp health: unexpected greeting: %s", strings.TrimSpace(greeting))
	}
	return nil
}

// EnsureNewsgroups creates spool directories and marks each group as
// known, seeded empty (first=1, last=0). Safe to call repeatedly —
// already-registered groups are left untouched. This is meant for
// post-boot registration of new groups; recovery of existing on-disk
// state is handled by reindex() at Start, not here. Invalid names
// are rejected up front so a typo in pipeline config can't silently
// create a non-canonical spool directory.
func (s *Server) EnsureNewsgroups(groups []string) error {
	// Validate every candidate before we touch any disk state — we
	// don't want to half-create a batch and then fail partway through.
	trimmed := make([]string, 0, len(groups))
	for _, g := range groups {
		g = strings.TrimSpace(g)
		if g == "" {
			continue
		}
		if err := validateNewsgroupName(g); err != nil {
			return fmt.Errorf("ensure newsgroups: %w", err)
		}
		trimmed = append(trimmed, g)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range trimmed {
		if err := s.spool.EnsureGroup(g); err != nil {
			return err
		}
		if _, ok := s.groups[g]; !ok {
			s.groups[g] = &groupState{first: 1, last: 0, seqs: map[int]string{}}
		}
	}
	return nil
}

// acceptLoop serves connections until the listener is closed by Stop.
func (s *Server) acceptLoop(ln net.Listener, done <-chan struct{}) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-done:
				return
			default:
				s.logger.Error("nntp accept error", "error", err)
				continue
			}
		}

		s.mu.Lock()
		if s.stopping {
			s.mu.Unlock()
			conn.Close() //nolint:errcheck
			return
		}
		s.wg.Add(1)
		// Register under the same lock that guards stopping so Stop()
		// either sees the new connection and closes it, or the
		// stopping branch above rejects the accept outright.
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				c.Close() //nolint:errcheck
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			newSession(s, c).run()
		}(conn)
	}
}

// reindex walks the spool root and rebuilds the groups + byMsgID maps.
// Called from Start; callers acquire no locks because the server isn't
// serving yet.
func (s *Server) reindex() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.groups = make(map[string]*groupState)
	s.byMsgID = make(map[string][]ArticleRef)

	// Walk every regular file under the spool root. Directories that
	// correspond to newsgroups contribute articles; non-numeric file
	// names (leafnode's bookkeeping, temp files) are skipped. Special
	// dirs like leaf.node / message.id / interesting.groups are left
	// alone.
	skipTopLevel := map[string]struct{}{
		"leaf.node":          {},
		"message.id":         {},
		"interesting.groups": {},
		"dormant.groups":     {},
		"failed.postings":    {},
		"in.coming":          {},
		"out.going":          {},
		"temp.files":         {},
	}

	err := filepath.WalkDir(s.spool.Root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			// Don't abort the entire index for a permission blip on one
			// file — log and continue so the rest of the spool is still
			// available.
			s.logger.Warn("nntp index: walk entry error",
				"path", path,
				"error", err,
			)
			return nil
		}
		if path == s.spool.Root {
			return nil
		}
		rel, relErr := filepath.Rel(s.spool.Root, path)
		if relErr != nil {
			return nil
		}
		// Top-level leafnode bookkeeping directories — don't descend.
		if d.IsDir() {
			if _, skip := skipTopLevel[rel]; skip {
				return filepath.SkipDir
			}
			return nil
		}

		// rel looks like "honeycomb/foo/pipeline/refine/42"; the final
		// path segment must be a sequence number.
		base := filepath.Base(rel)
		seq, err := strconv.Atoi(base)
		if err != nil {
			return nil // skip temp files, hidden files, etc.
		}
		groupPath := filepath.Dir(rel)
		group := strings.ReplaceAll(filepath.ToSlash(groupPath), "/", ".")
		if group == "" || group == "." {
			return nil
		}
		// Defence in depth: if a non-canonical directory somehow landed
		// in the spool (operator tampering, migration bug), skip it
		// rather than reindex it under a name that could alias a
		// legitimate group on disk.
		if err := validateNewsgroupName(group); err != nil {
			s.logger.Warn("nntp index: skipping non-canonical group",
				"group", group,
				"path", path,
				"error", err,
			)
			return nil
		}

		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			s.logger.Warn("nntp index: read article", "path", path, "error", readErr)
			return nil
		}
		msgid := ExtractMessageID(raw)

		gs, ok := s.groups[group]
		if !ok {
			gs = &groupState{first: seq, last: seq, seqs: map[int]string{}}
			s.groups[group] = gs
		}
		if seq < gs.first {
			gs.first = seq
		}
		if seq > gs.last {
			gs.last = seq
		}
		gs.seqs[seq] = msgid
		if msgid != "" {
			s.byMsgID[msgid] = append(s.byMsgID[msgid], ArticleRef{Group: group, Seq: seq})
		}
		return nil
	})
	if err != nil {
		return err
	}
	// Ensure every tracked group has a valid first/last pair. An empty
	// directory leaves first=1,last=0 which is the "no articles"
	// convention RFC 3977 §6.1.1 expects for GROUP.
	for _, gs := range s.groups {
		if len(gs.seqs) == 0 {
			gs.first = 1
			gs.last = 0
		}
	}
	return nil
}

// resolveByMsgID returns the best ArticleRef + raw bytes for a
// Message-ID, or false if unknown. preferredGroup is an optional hint —
// when non-empty and the article has a copy in that group, we return
// the matching ref so the caller's status line can include the correct
// sequence number. Otherwise the first indexed copy wins (the primary).
// Read-only; uses the shared RLock.
func (s *Server) resolveByMsgID(msgid, preferredGroup string) (ArticleRef, []byte, bool) {
	s.mu.RLock()
	refs, ok := s.byMsgID[msgid]
	s.mu.RUnlock()
	if !ok || len(refs) == 0 {
		return ArticleRef{}, nil, false
	}
	ref := refs[0]
	if preferredGroup != "" {
		for _, r := range refs {
			if r.Group == preferredGroup {
				ref = r
				break
			}
		}
	}
	raw, err := s.spool.ReadArticle(ref.Group, ref.Seq)
	if err != nil {
		return ArticleRef{}, nil, false
	}
	return ref, raw, true
}

// resolveByGroupSeq looks up an article by group+sequence. Returns raw
// bytes + the Message-ID or false if not found.
func (s *Server) resolveByGroupSeq(group string, seq int) ([]byte, string, bool) {
	s.mu.RLock()
	gs, ok := s.groups[group]
	var msgid string
	if ok {
		msgid = gs.seqs[seq]
	}
	s.mu.RUnlock()
	if !ok {
		return nil, "", false
	}
	raw, err := s.spool.ReadArticle(group, seq)
	if err != nil {
		return nil, "", false
	}
	return raw, msgid, true
}

// groupInfo returns (first, last, count, known) for a newsgroup.
func (s *Server) groupInfo(group string) (first, last, count int, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gs, known := s.groups[group]
	if !known {
		return 0, 0, 0, false
	}
	return gs.first, gs.last, len(gs.seqs), true
}

// groupSeqs returns a sorted slice of sequence numbers in a group
// within [from, to]. to <= 0 means "open-ended" (use last).
func (s *Server) groupSeqs(group string, from, to int) []int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gs, ok := s.groups[group]
	if !ok {
		return nil
	}
	if to <= 0 || to > gs.last {
		to = gs.last
	}
	if from < gs.first {
		from = gs.first
	}
	if from > to {
		return nil
	}
	var out []int
	for seq := range gs.seqs {
		if seq >= from && seq <= to {
			out = append(out, seq)
		}
	}
	sort.Ints(out)
	return out
}

// storeArticleMulti atomically stores an article across one or more
// newsgroups. Either every group receives the copy or none do: if any
// write fails, previously-written copies are rolled back before the
// error is returned, and the in-memory index is left untouched.
//
// To avoid head-of-line blocking for concurrent readers, the actual
// disk write happens to a staging area outside the global Server.mu
// lock. Articles are then linked into their final positions using fast
// atomic operations under a narrow lock.
func (s *Server) storeArticleMulti(groups []string, msgid string, raw []byte) ([]ArticleRef, error) {
	if len(groups) == 0 {
		return nil, fmt.Errorf("storeArticleMulti: no groups")
	}
	for _, g := range groups {
		if err := validateNewsgroupName(g); err != nil {
			return nil, fmt.Errorf("storeArticleMulti: %w", err)
		}
	}

	// Dedupe while preserving order so callers can still refer to a
	// "primary" (first) group for logging.
	seen := make(map[string]struct{}, len(groups))
	uniq := make([]string, 0, len(groups))
	for _, g := range groups {
		if _, dup := seen[g]; dup {
			continue
		}
		seen[g] = struct{}{}
		uniq = append(uniq, g)
	}

	// Phase 0: stage the article write AND ensure every target group
	// directory exists, both outside the global lock. EnsureGroup is
	// idempotent MkdirAll, safe to run without serialization, and
	// pulling it out of Phase 2 means the link/rename ops under the
	// lock are pure atomic filesystem operations with no MkdirAll
	// syscall on the critical path — the whole point of Approach C.
	tmpPath, err := s.spool.CreateTempArticle(raw)
	if err != nil {
		return nil, fmt.Errorf("stage article: %w", err)
	}
	defer os.Remove(tmpPath) //nolint:errcheck
	for _, g := range uniq {
		if err := s.spool.EnsureGroup(g); err != nil {
			return nil, fmt.Errorf("ensure group %s: %w", g, err)
		}
	}

	s.mu.Lock()

	// Authoritative duplicate-Message-ID check: performed under the
	// write lock so two concurrent POSTs with the same ID can't both
	// pass a cheaper pre-check and both commit.
	if msgid != "" {
		if _, dup := s.byMsgID[msgid]; dup {
			s.mu.Unlock()
			return nil, ErrDuplicateMessageID
		}
	}

	// Phase 1: register any new groups in the index and allocate a seq
	// per target. Group directories already exist on disk from Phase 0
	// (idempotent ensure), so this is purely in-memory map work — no
	// filesystem syscalls on the critical path. Index commits stay in
	// Phase 3.
	type allocation struct {
		group string
		seq   int
		gs    *groupState
	}
	allocs := make([]allocation, 0, len(uniq))
	newGroups := make([]string, 0)

	rollbackGroups := func() {
		for _, g := range newGroups {
			delete(s.groups, g)
		}
	}

	for _, g := range uniq {
		gs, ok := s.groups[g]
		if !ok {
			gs = &groupState{first: 1, last: 0, seqs: map[int]string{}}
			s.groups[g] = gs
			newGroups = append(newGroups, g)
		}
		allocs = append(allocs, allocation{group: g, seq: gs.last + 1, gs: gs})
	}

	// Phase 2: finalize links. On failure, delete anything already
	// linked and any groups we tentatively registered, then bail.
	linked := make([]allocation, 0, len(allocs))
	for i, a := range allocs {
		var err error
		if i == len(allocs)-1 {
			// Last one: rename instead of link to save an I/O op and
			// handle the temp file cleanup.
			err = s.spool.RenameArticle(tmpPath, a.group, a.seq)
		} else {
			err = s.spool.LinkArticle(tmpPath, a.group, a.seq)
		}

		if err != nil {
			for _, l := range linked {
				if remErr := s.spool.RemoveArticle(l.group, l.seq); remErr != nil {
					s.logger.Warn("nntp store: rollback remove failed",
						"group", l.group, "seq", l.seq, "error", remErr)
				}
			}
			rollbackGroups()
			s.mu.Unlock()
			return nil, fmt.Errorf("finalize %s:%d: %w", a.group, a.seq, err)
		}
		linked = append(linked, a)
	}

	// Phase 3: commit in-memory state. Now that every copy is on
	// disk, update group metadata and byMsgID.
	refs := make([]ArticleRef, 0, len(allocs))
	for _, a := range allocs {
		a.gs.last = a.seq
		if a.gs.first == 0 {
			a.gs.first = 1
		}
		a.gs.seqs[a.seq] = msgid
		if msgid != "" {
			s.byMsgID[msgid] = append(s.byMsgID[msgid], ArticleRef{Group: a.group, Seq: a.seq})
		}
		refs = append(refs, ArticleRef{Group: a.group, Seq: a.seq})
	}
	s.mu.Unlock()
	return refs, nil
}

// knownGroups returns a sorted snapshot of registered newsgroup names.
// Used by LIST ACTIVE and for debug dumps.
func (s *Server) knownGroups() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.groups))
	for g := range s.groups {
		out = append(out, g)
	}
	sort.Strings(out)
	return out
}
