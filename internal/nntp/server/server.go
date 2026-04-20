package server

import (
	"context"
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
	groups  map[string]*groupState // group name → state
	byMsgID map[string]ArticleRef  // Message-ID → article location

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
		byMsgID: make(map[string]ArticleRef),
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
// known. Safe to call repeatedly; it's idempotent and will only bump
// the last-seen sequence if articles already exist on disk.
func (s *Server) EnsureNewsgroups(groups []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range groups {
		g = strings.TrimSpace(g)
		if g == "" {
			continue
		}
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
	s.byMsgID = make(map[string]ArticleRef)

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
			s.byMsgID[msgid] = ArticleRef{Group: group, Seq: seq}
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

// resolveByMsgID returns the ArticleRef + raw bytes for a Message-ID,
// or false if unknown. Read-only; uses the shared RLock.
func (s *Server) resolveByMsgID(msgid string) (ArticleRef, []byte, bool) {
	s.mu.RLock()
	ref, ok := s.byMsgID[msgid]
	s.mu.RUnlock()
	if !ok {
		return ArticleRef{}, nil, false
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

// storeArticle assigns a sequence number, writes the article to disk,
// and updates the index. Returns the assigned (group, seq) pair.
// msgid may be empty; the indexer tolerates missing IDs though clients
// should always supply one for Honeycomb articles.
func (s *Server) storeArticle(group, msgid string, raw []byte) (int, error) {
	s.mu.Lock()
	gs, ok := s.groups[group]
	if !ok {
		// Posting into an unknown group is OK — create it on demand so
		// clients can POST without an explicit EnsureNewsgroups pass.
		if err := s.spool.EnsureGroup(group); err != nil {
			s.mu.Unlock()
			return 0, err
		}
		gs = &groupState{first: 1, last: 0, seqs: map[int]string{}}
		s.groups[group] = gs
	}
	seq := gs.last + 1
	// Keep the index consistent: write first (outside the lock would be
	// ideal), but release mu before disk I/O would open a race where two
	// POSTs pick the same seq. The hot path is small: we allocate the
	// seq, hold mu, and do the disk write. Callers should not POST at a
	// rate that makes this contention matter.
	if err := s.spool.WriteArticle(group, seq, raw); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	gs.last = seq
	if gs.first == 0 {
		gs.first = 1
	}
	gs.seqs[seq] = msgid
	if msgid != "" {
		s.byMsgID[msgid] = ArticleRef{Group: group, Seq: seq}
	}
	s.mu.Unlock()
	return seq, nil
}

// hasMessageID reports whether a Message-ID is already indexed.
func (s *Server) hasMessageID(msgid string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.byMsgID[msgid]
	return ok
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
