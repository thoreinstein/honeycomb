package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// session holds per-connection state. A session is spawned by
// Server.acceptLoop and owns its underlying net.Conn for the duration
// of the connection.
type session struct {
	srv  *Server
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
	// group is the currently selected newsgroup (empty = none).
	group string
	// currentSeq is the per-session "current article number" (RFC 3977
	// §6.1.1) within the selected group. 0 means no current article —
	// e.g. because no group is selected or the group is empty.
	currentSeq int
	closed     bool
}

// idleTimeout bounds how long a session can sit idle between commands.
// Generous because Honeycomb clients are long-lived, but finite so a
// wedged peer can't leak a goroutine forever.
const idleTimeout = 5 * time.Minute

// newSession wires a connection into the server's session type.
func newSession(srv *Server, conn net.Conn) *session {
	return &session{
		srv:  srv,
		conn: conn,
		r:    bufio.NewReader(conn),
		w:    bufio.NewWriter(conn),
	}
}

// run is the per-session command loop. It ends when the client sends
// QUIT, the server closes the listener, or I/O fails.
func (s *session) run() {
	// Greeting — per RFC 3977 §5.1.1, 200 means "posting allowed".
	if err := s.writeLine("200 honeycomb NNTP server ready"); err != nil {
		return
	}
	for !s.closed {
		if err := s.conn.SetReadDeadline(time.Now().Add(idleTimeout)); err != nil {
			return
		}
		line, err := s.r.ReadString('\n')
		if err != nil {
			// Normal disconnect on EOF; log anything else.
			if !errors.Is(err, io.EOF) && !isNetClosed(err) {
				s.srv.logger.Debug("nntp session read error", "error", err)
			}
			return
		}
		cmd, args := parseCommand(line)
		if cmd == "" {
			continue
		}
		s.dispatch(cmd, args)
	}
}

// parseCommand splits a wire line into an uppercase verb and the
// remainder (trimmed of CRLF). Empty inputs map to ("", "").
func parseCommand(line string) (verb, args string) {
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return "", ""
	}
	space := strings.IndexAny(line, " \t")
	if space < 0 {
		return strings.ToUpper(line), ""
	}
	return strings.ToUpper(line[:space]), strings.TrimSpace(line[space+1:])
}

// dispatch routes a command to its handler. Unknown commands get the
// RFC 3977 §3.2.1 500 response.
func (s *session) dispatch(cmd, args string) {
	switch cmd {
	case "QUIT":
		s.handleQuit()
	case "MODE":
		s.handleMode(args)
	case "CAPABILITIES":
		s.handleCapabilities()
	case "GROUP":
		s.handleGroup(args)
	case "LIST":
		s.handleList(args)
	case "ARTICLE":
		s.handleArticle(args)
	case "HEAD":
		s.handleHead(args)
	case "BODY":
		s.handleBody(args)
	case "STAT":
		s.handleStat(args)
	case "POST":
		s.handlePost()
	case "IHAVE":
		// We don't participate in NNTP feeding; reject cleanly so a
		// misconfigured peer sees a specific response rather than a
		// generic 500.
		_ = s.writeLine("435 article not wanted")
	case "XHDR", "HDR":
		s.handleXHDR(args)
	case "DATE":
		_ = s.writeLine("111 " + time.Now().UTC().Format("20060102150405"))
	case "HELP":
		s.handleHelp()
	default:
		_ = s.writeLine("500 unknown command")
	}
}

func (s *session) handleQuit() {
	_ = s.writeLine("205 closing connection")
	s.closed = true
}

// handleMode supports MODE READER (RFC 3977 §5.3) — returns 200 or
// 201. We're always "posting allowed", so 200.
func (s *session) handleMode(args string) {
	if strings.EqualFold(args, "READER") {
		_ = s.writeLine("200 reader mode, posting allowed")
		return
	}
	_ = s.writeLine("501 unknown MODE")
}

// handleCapabilities replies with the minimum set of capabilities a
// Honeycomb client cares about. Matches §5.2 of RFC 3977 plus XHDR
// (carried over from RFC 2980) since the TUI uses it for threading.
//
// Only advertise what the dispatch actually handles: advertising
// capabilities we don't implement produces 500/501 responses to
// capability-trusting clients. LIST variants beyond ACTIVE and the
// OVER/NEWSGROUPS commands are deferred to future work.
func (s *session) handleCapabilities() {
	lines := []string{
		"101 Capability list:",
		"VERSION 2",
		"READER",
		"POST",
		"LIST ACTIVE",
		"XHDR",
		"HDR",
		".",
	}
	for _, l := range lines {
		if err := s.writeLine(l); err != nil {
			return
		}
	}
}

// handleGroup selects a newsgroup. RFC 3977 §6.1.1: response is
// "211 count first last name". Per the RFC, GROUP sets the current
// article number to the first article in the group, or to no-current
// if the group is empty.
func (s *session) handleGroup(args string) {
	name := strings.TrimSpace(args)
	if name == "" {
		_ = s.writeLine("501 missing newsgroup name")
		return
	}
	first, last, count, ok := s.srv.groupInfo(name)
	if !ok {
		_ = s.writeLine("411 no such newsgroup: " + name)
		return
	}
	s.group = name
	if count > 0 {
		s.currentSeq = first
	} else {
		s.currentSeq = 0
	}
	_ = s.writeLine(fmt.Sprintf("211 %d %d %d %s", count, first, last, name))
}

// handleList covers LIST ACTIVE (plain LIST is an alias). Returns one
// line per known group in "name last first flag" format, matching what
// most readers expect.
func (s *session) handleList(args string) {
	sub := strings.ToUpper(strings.TrimSpace(args))
	if sub != "" && sub != "ACTIVE" && !strings.HasPrefix(sub, "ACTIVE ") {
		_ = s.writeLine("501 unsupported LIST variant")
		return
	}
	if err := s.writeLine("215 list of newsgroups follows"); err != nil {
		return
	}
	for _, name := range s.srv.knownGroups() {
		first, last, _, _ := s.srv.groupInfo(name)
		if err := s.writeLine(fmt.Sprintf("%s %d %d y", name, last, first)); err != nil {
			return
		}
	}
	_ = s.writeLine(".")
}

// articleArg parses the argument to ARTICLE/HEAD/BODY/STAT. It returns
// either a Message-ID (angle-brackets preserved), a numeric sequence,
// or the current-article shorthand (empty arg).
type articleArg struct {
	msgID  string // non-empty if argument was a <msgid>
	seq    int    // valid if msgID == "" and arg was numeric
	hasSeq bool   // distinguish seq==0 from "no argument"
}

func parseArticleArg(s string) (articleArg, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return articleArg{}, nil
	}
	if strings.HasPrefix(s, "<") && strings.HasSuffix(s, ">") {
		return articleArg{msgID: s}, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return articleArg{}, fmt.Errorf("invalid article specifier: %q", s)
	}
	return articleArg{seq: n, hasSeq: true}, nil
}

// resolveArticle maps an argument onto a raw article body and its
// Message-ID + sequence (if known). The boolean distinguishes "not
// found" from genuine errors.
//
// advanceCurrent is true when the resolved article should become the
// session's new current article (RFC 3977 §6.2.1: successful numeric or
// no-arg ARTICLE/HEAD/BODY/STAT advance the pointer; Message-ID form
// does not).
func (s *session) resolveArticle(arg articleArg) (raw []byte, msgID string, seq int, status string, advanceCurrent bool) {
	if arg.msgID != "" {
		// Pass the selected group as a hint so cross-posted articles
		// resolve to the copy in the current group — otherwise
		// ARTICLE <msgid> after GROUP b for an article cross-posted
		// to a,b would report seq=0 even though b has its own copy.
		ref, body, ok := s.srv.resolveByMsgID(arg.msgID, s.group)
		if !ok {
			return nil, "", 0, "430 no such article", false
		}
		// Sequence only makes sense when the Message-ID is in the
		// currently-selected group; otherwise NNTP convention is 0
		// (RFC 3977 §6.2.1.2).
		n := 0
		if s.group != "" && ref.Group == s.group {
			n = ref.Seq
		}
		return body, arg.msgID, n, "", false
	}
	// Numeric or no-arg form requires a selected group. Check this
	// before the no-current-article guard so a client that sends
	// ARTICLE with no group gets the correct 412.
	if s.group == "" {
		return nil, "", 0, "412 no newsgroup selected", false
	}
	target := arg.seq
	if !arg.hasSeq {
		// No argument: use the session's current article number.
		if s.currentSeq == 0 {
			return nil, "", 0, "420 no current article", false
		}
		target = s.currentSeq
	}
	body, id, ok := s.srv.resolveByGroupSeq(s.group, target)
	if !ok {
		return nil, "", 0, "423 no such article in group", false
	}
	return body, id, target, "", true
}

func (s *session) handleArticle(args string) {
	arg, err := parseArticleArg(args)
	if err != nil {
		_ = s.writeLine("501 " + err.Error())
		return
	}
	raw, msgID, seq, errLine, advance := s.resolveArticle(arg)
	if errLine != "" {
		_ = s.writeLine(errLine)
		return
	}
	if advance {
		s.currentSeq = seq
	}
	if err := s.writeLine(fmt.Sprintf("220 %d %s article", seq, orNoID(msgID))); err != nil {
		return
	}
	s.writeDotBody(raw)
}

func (s *session) handleHead(args string) {
	arg, err := parseArticleArg(args)
	if err != nil {
		_ = s.writeLine("501 " + err.Error())
		return
	}
	raw, msgID, seq, errLine, advance := s.resolveArticle(arg)
	if errLine != "" {
		_ = s.writeLine(errLine)
		return
	}
	if advance {
		s.currentSeq = seq
	}
	head, _ := splitHeaderBody(raw)
	if err := s.writeLine(fmt.Sprintf("221 %d %s head", seq, orNoID(msgID))); err != nil {
		return
	}
	s.writeDotBody(head)
}

func (s *session) handleBody(args string) {
	arg, err := parseArticleArg(args)
	if err != nil {
		_ = s.writeLine("501 " + err.Error())
		return
	}
	raw, msgID, seq, errLine, advance := s.resolveArticle(arg)
	if errLine != "" {
		_ = s.writeLine(errLine)
		return
	}
	if advance {
		s.currentSeq = seq
	}
	_, body := splitHeaderBody(raw)
	if err := s.writeLine(fmt.Sprintf("222 %d %s body", seq, orNoID(msgID))); err != nil {
		return
	}
	s.writeDotBody(body)
}

func (s *session) handleStat(args string) {
	arg, err := parseArticleArg(args)
	if err != nil {
		_ = s.writeLine("501 " + err.Error())
		return
	}
	_, msgID, seq, errLine, advance := s.resolveArticle(arg)
	if errLine != "" {
		_ = s.writeLine(errLine)
		return
	}
	if advance {
		s.currentSeq = seq
	}
	_ = s.writeLine(fmt.Sprintf("223 %d %s status", seq, orNoID(msgID)))
}

// handlePost reads an article body from the client (dot-terminated),
// validates it minimally, stores it, and replies 240 or 441.
func (s *session) handlePost() {
	if err := s.writeLine("340 send article; end with <CR-LF>.<CR-LF>"); err != nil {
		return
	}

	raw, err := s.readDotBody()
	if err != nil {
		s.srv.logger.Debug("nntp POST read error", "error", err)
		_ = s.writeLine("441 posting failed: " + err.Error())
		return
	}

	// Extract minimal headers needed to route the article. We intentionally
	// do not run protocol.ParseArticle here — the server must remain
	// tolerant of any RFC 2822-shaped article, not just Honeycomb's
	// schema, so other tools can publish compatible content too.
	msgID := ExtractHeader(raw, "Message-ID")
	newsgroups := ExtractHeader(raw, "Newsgroups")
	if newsgroups == "" {
		_ = s.writeLine("441 posting failed: missing Newsgroups header")
		return
	}
	if msgID == "" {
		_ = s.writeLine("441 posting failed: missing Message-ID header")
		return
	}
	// POST can target multiple newsgroups (comma-separated). storeArticleMulti
	// writes every copy atomically — either all groups receive the article or
	// none do — so partial-failure states can't be hidden behind a 240.
	groups := splitGroups(newsgroups)
	if len(groups) == 0 {
		_ = s.writeLine("441 posting failed: empty Newsgroups header")
		return
	}
	// Validate every target newsgroup before we do any storage work.
	// A non-canonical name (e.g. containing "/") would alias onto the
	// spool path of a legitimate dotted group and change identity on
	// the next restart. Rejecting at the protocol boundary keeps the
	// spool layout stable across sessions.
	for _, g := range groups {
		if err := validateNewsgroupName(g); err != nil {
			_ = s.writeLine("441 posting failed: invalid newsgroup name: " + err.Error())
			return
		}
	}

	// Canonical line endings on disk: CRLF, matching leafnode's output
	// so external tools see the wire format they expect.
	raw = canonicalizeCRLF(raw)

	// Duplicate-Message-ID detection lives inside storeArticleMulti so
	// the check and the commit share a single write lock — two
	// concurrent POSTs racing with the same ID can't both win. Per
	// RFC 3977 §6.3.1, 441 is appropriate for "this article was rejected".
	if _, err := s.srv.storeArticleMulti(groups, msgID, raw); err != nil {
		if errors.Is(err, ErrDuplicateMessageID) {
			_ = s.writeLine("441 posting failed: duplicate Message-ID " + msgID)
			return
		}
		_ = s.writeLine("441 posting failed: " + err.Error())
		return
	}
	_ = s.writeLine("240 article received")
}

// handleXHDR implements XHDR <header> <range> (RFC 2980 §9.5) in the
// subset the Honeycomb TUI uses. Requires a selected group; the range
// is NNTP-style (e.g. "1-", "10-20", "5").
func (s *session) handleXHDR(args string) {
	fields := strings.Fields(args)
	if len(fields) < 2 {
		_ = s.writeLine("501 XHDR requires a header name and range")
		return
	}
	header := fields[0]
	rangeSpec := fields[1]
	if s.group == "" {
		_ = s.writeLine("412 no newsgroup selected")
		return
	}
	from, to, err := parseRange(rangeSpec)
	if err != nil {
		_ = s.writeLine("501 " + err.Error())
		return
	}
	seqs := s.srv.groupSeqs(s.group, from, to)
	if err := s.writeLine(fmt.Sprintf("221 %s headers follow", header)); err != nil {
		return
	}
	for _, seq := range seqs {
		raw, _, ok := s.srv.resolveByGroupSeq(s.group, seq)
		if !ok {
			continue
		}
		value := ExtractHeader(raw, header)
		if value == "" {
			// RFC 2980 leaves absent-header formatting up to servers;
			// leafnode emits a blank line, which the Honeycomb client
			// tolerates — match that so XHDR responses are byte-stable
			// across the transition.
			if err := s.writeLine(""); err != nil {
				return
			}
			continue
		}
		if err := s.writeLine(fmt.Sprintf("%d %s", seq, value)); err != nil {
			return
		}
	}
	_ = s.writeLine(".")
}

// handleHelp is required by some clients; emit a brief summary.
func (s *session) handleHelp() {
	lines := []string{
		"100 help text follows",
		"Supported: CAPABILITIES GROUP LIST ARTICLE HEAD BODY STAT POST XHDR HDR DATE MODE QUIT",
		".",
	}
	for _, l := range lines {
		if err := s.writeLine(l); err != nil {
			return
		}
	}
}

// parseRange understands "N", "N-", "N-M". Open ranges return to=0.
func parseRange(s string) (from, to int, err error) {
	if s == "" {
		return 0, 0, fmt.Errorf("empty range")
	}
	if fromStr, toStr, ok := strings.Cut(s, "-"); ok {
		if fromStr != "" {
			if from, err = strconv.Atoi(fromStr); err != nil {
				return 0, 0, fmt.Errorf("invalid range start %q", fromStr)
			}
		} else {
			from = 1
		}
		if toStr != "" {
			if to, err = strconv.Atoi(toStr); err != nil {
				return 0, 0, fmt.Errorf("invalid range end %q", toStr)
			}
		} else {
			to = 0 // open-ended
		}
		return from, to, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid range %q", s)
	}
	return n, n, nil
}

// writeLine writes a single CRLF-terminated line and flushes.
func (s *session) writeLine(line string) error {
	if _, err := fmt.Fprintf(s.w, "%s\r\n", line); err != nil {
		return err
	}
	return s.w.Flush()
}

// writeDotBody sends a multi-line body followed by "." on its own line.
// Raw is assumed to be CRLF-normalised already (handlePost canonicalises
// on ingest; reindex reads whatever is on disk).
func (s *session) writeDotBody(raw []byte) {
	// Iterate line-by-line so we can dot-stuff leading-period lines.
	text := string(raw)
	// Strip at most one trailing CRLF — a single trailing newline is
	// normal for on-disk articles and would otherwise become a stray
	// blank line before the dot terminator. A greedy strip here is
	// wrong: empty-body articles end "<last header>\r\n\r\n" (the
	// blank line IS the header/body separator), and trimming every
	// trailing CRLF collapses the article to headers-only on the
	// wire, breaking downstream parsers that require the separator.
	text = strings.TrimSuffix(text, "\r\n")
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, ".") {
			line = "." + line
		}
		if _, err := fmt.Fprintf(s.w, "%s\r\n", line); err != nil {
			return
		}
	}
	if _, err := fmt.Fprint(s.w, ".\r\n"); err != nil {
		return
	}
	_ = s.w.Flush()
}

// readDotBody reads a dot-terminated block from the client, undoing
// dot-stuffing and reassembling as CRLF-terminated bytes.
func (s *session) readDotBody() ([]byte, error) {
	var buf []byte
	for {
		line, err := s.r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "." {
			return buf, nil
		}
		if strings.HasPrefix(line, "..") {
			line = line[1:]
		}
		buf = append(buf, []byte(line)...)
		buf = append(buf, '\r', '\n')
	}
}

// splitHeaderBody returns (header-bytes, body-bytes) split on the first
// CRLFCRLF. If no separator is found, the whole input is considered
// headers and body is empty.
func splitHeaderBody(raw []byte) (head, body []byte) {
	sep := []byte("\r\n\r\n")
	idx := indexOf(raw, sep)
	if idx < 0 {
		return raw, nil
	}
	return raw[:idx], raw[idx+len(sep):]
}

// indexOf locates needle in haystack; -1 if not found. Tiny helper to
// keep splitHeaderBody self-contained.
func indexOf(haystack, needle []byte) int {
	if len(needle) == 0 || len(needle) > len(haystack) {
		return -1
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if bytesEqual(haystack[i:i+len(needle)], needle) {
			return i
		}
	}
	return -1
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// canonicalizeCRLF normalises every line ending to CRLF so the on-disk
// article is byte-identical regardless of whether the client used
// CRLF, lone CR, or lone LF.
func canonicalizeCRLF(raw []byte) []byte {
	s := strings.ReplaceAll(string(raw), "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = strings.ReplaceAll(s, "\n", "\r\n")
	return []byte(s)
}

// splitGroups parses a comma-separated Newsgroups header value, stripping
// whitespace. Empty entries are discarded.
func splitGroups(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// orNoID returns "<0>" for an empty Message-ID — RFC 3977 requires a
// non-empty token in the status line, and "<0>" is the common
// placeholder when the actual ID is unknown (e.g. an indexed article
// that was missing its Message-ID header).
func orNoID(id string) string {
	if id == "" {
		return "<0>"
	}
	return id
}

// isNetClosed reports whether err signals a graceful network shutdown
// — the listener or conn was closed from under us. Uses errors.Is on
// net.ErrClosed so wrapped errors still match; the bare "use of closed
// network connection" text was brittle across platforms and versions.
func isNetClosed(err error) bool {
	return errors.Is(err, net.ErrClosed)
}
