// Package overlay — detail.go implements the Diagnostic Run Viewer, a
// read-only overlay that reconstructs the execution flow of a historical
// pipeline run from RunStore + NNTP. See DiagnosticModel for the MVU
// contract and FetchDiagnosticCmd for the data-retrieval entry point.
package overlay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/chat"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// DiagnosticNNTPClient is the subset of nntp.Client the detail-view
// fetcher needs. Defined as an interface so tests can stub the network
// without wiring a real listener, and so the overlay package doesn't
// have to import a concrete client type into its public surface.
type DiagnosticNNTPClient interface {
	Group(name string) (count, first, last int, err error)
	ArticleByID(messageID string) (string, error)
	XHDR(header, rangeSpec string) ([]nntp.XHDREntry, error)
	Close() error
}

// DiagnosticNNTPDialer opens a client against the substrate. Callers
// that want to skip NNTP enrichment entirely should pass a nil dialer;
// a non-nil dialer must return a non-nil client whenever err is nil, so
// the fetcher can safely use and close it. The RunStore-only view is
// still useful, just less detailed, when no dialer is configured. The
// fetcher also defends against a misbehaving dialer that returns
// (nil, nil) — see fetchDiagnostic — but the contract above is the
// one to hold callers to.
type DiagnosticNNTPDialer func(ctx context.Context) (DiagnosticNNTPClient, error)

// fetchDiagnosticTimeout bounds a single diagnostic fetch so a wedged
// Dolt or NNTP server can't hang the TUI. 10s is generous for a local
// substrate — the fetch pulls StageHistory + one or two NNTP round
// trips per stage — while still surfacing a timeout error quickly enough
// that the operator can retry without re-opening the overlay.
const fetchDiagnosticTimeout = 10 * time.Second

// DiagnosticFetchedMsg carries the reconstructed run record back to the
// overlay. Err is non-nil on any store or NNTP failure and causes the
// view to render an error body instead of the chain. Record is zero
// when the store returned ErrRunNotFound; the view distinguishes this
// case from other errors so the operator sees "run no longer tracked"
// rather than a generic failure.
type DiagnosticFetchedMsg struct {
	Record DiagnosticRun
	Err    error
}

// DiagnosticRun is the reconstructed view of a pipeline run. It folds
// together the RunStore record, every StageRecord executed for the run,
// and the NNTP articles those stages posted. The shape is intentionally
// flat (one slice of DiagnosticEntry) so rendering can stream through
// the chain in order without traversing nested maps.
type DiagnosticRun struct {
	// Run is the top-level record (state, ticket id, retry count, ...).
	// Zero when the run no longer exists in the store.
	Run broker.RunRecord
	// Entries is the ordered sequence of stage-level events that make
	// up the run's history. See DiagnosticEntry for the per-entry
	// contract.
	Entries []DiagnosticEntry
}

// DiagnosticEntry represents a single stage execution — the primary
// result article posted by the agent, plus any associated verdict
// (from RunStore.GateVerdict) and the Message-IDs of any verbose-log
// children discovered via XHDR. Child articles are referenced by ID
// rather than inlined so memory stays proportional to chain length,
// not total article volume.
type DiagnosticEntry struct {
	Stage broker.StageRecord
	// Verdict is populated when a gate recorded a PASS/FAIL for this
	// (stage, gate-index). Zero-valued Verdict.Result means no verdict
	// was recorded — distinct from an explicit empty string.
	Verdict broker.Verdict
	// HasVerdict is true when the store returned a verdict record.
	// Decoupled from Verdict.Result != "" so callers can tell "no
	// verdict posted yet" from "verdict posted but couldn't parse a
	// PASS/FAIL line".
	HasVerdict bool
	// Article holds the parsed NNTP result article, when it could be
	// fetched. Zero when the stage record pointed at a missing or
	// unreadable Message-ID — the viewer still shows the stage row
	// with a "(article unavailable)" hint so the absence is visible.
	Article protocol.Article
	// HasArticle is true when Article was populated successfully.
	// Mirrors HasVerdict's rationale: distinguishes "fetch failed"
	// from "article had an empty Subject".
	HasArticle bool
	// VerboseIDs lists the Message-IDs of verbose-output articles
	// discovered via XHDR with X-Honeycomb-Parent == Stage.ResultMessageID.
	// Populated lazily — the viewer only fetches their bodies when the
	// operator toggles verbose mode for the entry.
	VerboseIDs []string
}

// DiagnosticModel is the read-only detail pane that displays a
// reconstructed DiagnosticRun. The model owns a single viewport and
// re-renders its content on every state change (verbose toggle,
// stage focus change, etc). Rendering is lazy — markdown runs through
// chat.Renderer only when the content actually needs to be produced.
type DiagnosticModel struct {
	runID    string
	record   DiagnosticRun
	err      error
	loaded   bool
	viewport viewport.Model

	// renderer lazily produces styled markdown for article bodies.
	// Nil when the model was constructed without a width budget; a
	// SetWidth call (or the initial NewDiagnostic) builds one sized
	// for the viewport's content area.
	renderer *chat.Renderer

	// verboseOn toggles whether verbose-log placeholders are expanded
	// in the view. The verbose bodies themselves are not fetched in
	// this phase — Phase 4 wires the on-demand fetch. For now the
	// flag gates whether the placeholders even show.
	verboseOn bool

	// focusIdx is the index into record.Entries of the currently-
	// focused stage. Used by the n/p navigation keys to jump the
	// viewport to the stage's rendered region. -1 when no entry has
	// focus yet (empty record or pre-load state).
	focusIdx int

	// entryOffsets holds the 0-based line number at which each entry
	// begins in the rebuilt viewport content. Populated by
	// rebuildContent alongside the body string so n/p can scroll the
	// viewport directly to a stage without re-measuring. Aligned with
	// record.Entries — entryOffsets[i] is the start line of entry i.
	entryOffsets []int

	width  int
	height int
}

// NewDiagnostic creates a DiagnosticModel sized for an overlay panel
// of width x height. The model starts in an unloaded state; callers
// should pair the constructor with FetchDiagnosticCmd so the overlay
// renders a "Loading…" placeholder until the fetch lands.
//
// runID is stored on the model so the title row can render "Run
// <truncated-id>" even before the fetch completes. The viewer never
// mutates broker state — runID is purely display + fetch-target.
func NewDiagnostic(runID string, width, height int) DiagnosticModel {
	vpWidth, vpHeight := diagnosticViewportSize(width, height)

	vp := viewport.New()
	vp.SoftWrap = true
	vp.SetWidth(vpWidth)
	vp.SetHeight(vpHeight)

	return DiagnosticModel{
		runID:    runID,
		viewport: vp,
		renderer: chat.NewRenderer(vpWidth),
		focusIdx: -1,
		width:    width,
		height:   height,
	}
}

// Init returns nil — the fetch command is issued by the caller in
// openDiagnosticOverlay so the overlay can render a Loading state
// before data arrives. Mirrors HistoryModel's Init shape.
func (m DiagnosticModel) Init() tea.Cmd {
	return nil
}

// diagnosticViewportSize computes the viewport inner dimensions for a
// panel of the given outer size. The panel reserves space for its
// border (2), the title row (1), and the hint footer (1). Guards
// against tiny terminals with a sane floor so narrow splits still
// render a scrollbar stub rather than panicking on a non-positive
// viewport.
func diagnosticViewportSize(width, height int) (w, h int) {
	w = max(width-2, 1)
	h = max(height-4, 1)
	return
}

// Update handles the fetch result, viewport scrolling, stage
// navigation (n/p), verbose toggle (v), and esc-to-dismiss.
//
// Key routing:
//
//   - Esc:           dismiss overlay.
//   - j/k/↑/↓:       viewport scroll (line-at-a-time).
//   - pgup/pgdn:     viewport scroll (page-at-a-time).
//   - ctrl+u/ctrl+d: viewport scroll (half-page-at-a-time).
//   - g/G:           top / bottom.
//   - n/p:           next / previous stage.
//   - v:             toggle verbose-log placeholder expansion.
//
// All other keys are swallowed so background keystrokes don't leak
// into chat/pipeline inputs while the overlay is active.
func (m DiagnosticModel) Update(msg tea.Msg) (DiagnosticModel, tea.Cmd) {
	switch msg := msg.(type) {
	case DiagnosticFetchedMsg:
		m.record = msg.Record
		m.err = msg.Err
		m.loaded = true
		// Default focus to the first entry when the chain is non-empty
		// so n/p navigation has a starting point. Stays at -1 on an
		// empty chain to match the "nothing to focus" view path.
		if len(m.record.Entries) > 0 {
			m.focusIdx = 0
		}
		m.rebuildContent()
		return m, nil

	case tea.KeyPressMsg:
		return m.handleKey(msg)
	}

	var cmd tea.Cmd
	m.viewport, cmd = m.viewport.Update(msg)
	return m, cmd
}

// handleKey centralises key-press routing. Extracted for the same
// "keep Update narrow" reason HistoryModel extracted its handler.
func (m DiagnosticModel) handleKey(msg tea.KeyPressMsg) (DiagnosticModel, tea.Cmd) {
	switch msg.String() {
	case "esc":
		return m, func() tea.Msg { return OverlayDismissMsg{} }
	case "g":
		m.viewport.GotoTop()
		return m, nil
	case "G":
		m.viewport.GotoBottom()
		return m, nil
	case "n":
		if len(m.record.Entries) > 0 && m.focusIdx < len(m.record.Entries)-1 {
			m.focusIdx++
			m.rebuildContent()
			m.scrollToFocus()
		}
		return m, nil
	case "p":
		if m.focusIdx > 0 {
			m.focusIdx--
			m.rebuildContent()
			m.scrollToFocus()
		}
		return m, nil
	case "v":
		m.verboseOn = !m.verboseOn
		m.rebuildContent()
		return m, nil
	case "j", "down", "k", "up", "pgdown", "pgup", "ctrl+d", "ctrl+u":
		var cmd tea.Cmd
		m.viewport, cmd = m.viewport.Update(msg)
		return m, cmd
	}
	return m, nil
}

// View renders the panel: title + run summary, viewport, and a hint
// line, wrapped in the shared OverlayBorderStyle. Matches the LogsModel
// and HistoryModel visual contract so all four overlays share a
// consistent purple-anchored chrome.
func (m DiagnosticModel) View() string {
	var body strings.Builder

	body.WriteString(m.titleLine())
	body.WriteString("\n")

	switch {
	case m.err != nil && errors.Is(m.err, broker.ErrRunNotFound):
		fmt.Fprintf(&body, "\n  Run %s is no longer tracked by the store.\n", truncate(m.runID, 12))
	case m.err != nil:
		fmt.Fprintf(&body, "\n  Error: %s\n", m.err)
	case !m.loaded:
		body.WriteString("\n  Loading diagnostic view…\n")
	case len(m.record.Entries) == 0:
		body.WriteString("\n  No stage history recorded for this run.\n")
	default:
		body.WriteString(m.viewport.View())
	}

	body.WriteString("\n")
	body.WriteString(m.hintLine())

	// Overlays use OverlayBorderStyle (Highlight / purple) so the modal
	// reads as a distinct visual layer above the dimmed workspace.
	return style.OverlayBorderStyle.
		Width(m.width).
		Height(m.height).
		Render(body.String())
}

// titleLine renders the top title row. Before load it shows just the
// run id; after load it appends the ticket and state for at-a-glance
// context. Keeps the whole line under panel width so it doesn't wrap
// into the border.
func (m DiagnosticModel) titleLine() string {
	if !m.loaded || m.err != nil {
		return fmt.Sprintf(" Run %s", truncate(m.runID, 12))
	}
	r := m.record.Run
	if r.RunID == "" {
		// Record came back empty (ErrRunNotFound path) but we still
		// have the caller's runID — show it so the user isn't staring
		// at a bare "Run".
		return fmt.Sprintf(" Run %s", truncate(m.runID, 12))
	}
	return fmt.Sprintf(
		" Run %s  ticket=%s  state=%s  stage=%s  retries=%d",
		truncate(r.RunID, 12),
		r.TicketID,
		string(r.State),
		string(r.Stage),
		r.RetryCount,
	)
}

// hintLine renders the keybind footer. Mirrors the format used by the
// other overlays so operators don't have to relearn the vocabulary.
func (m DiagnosticModel) hintLine() string {
	verbose := "off"
	if m.verboseOn {
		verbose = "on"
	}
	return fmt.Sprintf(
		" j/k=scroll  ^d/^u=half-page  g/G=top/bottom  n/p=stage  v=verbose(%s)  Esc=close",
		verbose,
	)
}

// rebuildContent re-renders the viewport body from the current record
// + focus + verbose state. The full body is assembled into a single
// string and handed to the viewport — glamour markdown is pre-rendered
// per entry so scrolling doesn't re-invoke the renderer.
//
// Populates m.entryOffsets with the starting line number of each
// entry so n/p can jump the viewport without re-measuring. Line count
// is computed by counting '\n' rather than Split-and-len so we don't
// allocate a throwaway slice for every rebuild — the overlay reruns
// this on every focus change, verbose toggle, and fetch.
//
// The function is a no-op when the record hasn't loaded; View() picks
// up the pre-load placeholder directly from m.loaded instead of
// building an empty viewport body.
func (m *DiagnosticModel) rebuildContent() {
	if !m.loaded || len(m.record.Entries) == 0 {
		m.entryOffsets = nil
		return
	}

	offsets := make([]int, 0, len(m.record.Entries))
	var buf strings.Builder
	lineCount := 0
	for i, entry := range m.record.Entries {
		if i > 0 {
			// Separator line between entries — render as a thin rule
			// so the operator can visually bound each stage block.
			buf.WriteString("\n")
			lineCount++
		}
		offsets = append(offsets, lineCount)
		rendered := m.renderEntry(i, entry)
		buf.WriteString(rendered)
		lineCount += strings.Count(rendered, "\n")
	}
	m.entryOffsets = offsets
	m.viewport.SetContent(buf.String())
}

// scrollToFocus centers (best-effort) the currently-focused entry in
// the viewport. Uses SetYOffset rather than GotoTop/GotoBottom so
// intermediate stages land in the middle of the visible window rather
// than snapping to the edges. A focused entry whose block is shorter
// than the viewport height still gets fully visible because we bias
// toward the start-of-entry line, not the centerline.
func (m *DiagnosticModel) scrollToFocus() {
	if m.focusIdx < 0 || m.focusIdx >= len(m.entryOffsets) {
		return
	}
	m.viewport.SetYOffset(m.entryOffsets[m.focusIdx])
}

// renderEntry formats a single DiagnosticEntry for the viewport.
// Output shape (one entry):
//
//	── stage[gate] @ started  [FOCUS]
//	  result: <message-id>   exit=<code>
//	  verdict: PASS|FAIL (rationale …)
//	  <rendered markdown body>
//	  verbose: <id-1>, <id-2>     ← only when v is toggled on
//
// The leading rule and focus marker give the operator a visual anchor
// when jumping between stages with n/p.
func (m DiagnosticModel) renderEntry(idx int, entry DiagnosticEntry) string {
	var b strings.Builder

	// Fall back to ASCII ornaments under non-UTF-8 locales so the
	// diagnostic view stays readable. Matches the gate used elsewhere
	// in the TUI (see internal/tui/chat/chat.go).
	rulePrefix := "--"
	focusLabel := "<"
	if style.SupportsUTF8() {
		rulePrefix = "──"
		focusLabel = "◀"
	}

	focusMark := ""
	if idx == m.focusIdx {
		focusMark = "  " + focusLabel + " focus"
	}
	fmt.Fprintf(&b, "%s %s[gate=%d] @ %s%s\n",
		rulePrefix,
		entry.Stage.Stage,
		entry.Stage.GateIndex,
		formatTimestamp(entry.Stage.StartedAt),
		focusMark,
	)

	if entry.Stage.ResultMessageID != "" {
		fmt.Fprintf(&b, "  result: %s   exit=%d\n", entry.Stage.ResultMessageID, entry.Stage.ExitCode)
	} else {
		fmt.Fprintf(&b, "  result: (none)   exit=%d\n", entry.Stage.ExitCode)
	}

	if entry.HasVerdict {
		if entry.Verdict.Rationale != "" {
			fmt.Fprintf(&b, "  verdict: %s (%s)\n", entry.Verdict.Result, entry.Verdict.Rationale)
		} else {
			fmt.Fprintf(&b, "  verdict: %s\n", entry.Verdict.Result)
		}
	}

	if entry.HasArticle {
		// Extract and surface PR / branch links before the body so
		// operators don't have to scroll through the prose to find
		// them. Separate from the body on purpose — the link is a
		// first-class diagnostic, not a footnote.
		if entry.Article.Branch != "" {
			fmt.Fprintf(&b, "  branch: %s\n", entry.Article.Branch)
		}
		body := entry.Article.Body
		if body != "" && m.renderer != nil {
			body = m.renderer.RenderMarkdown(body)
		}
		if body != "" {
			b.WriteString(indentLines(body, "  "))
			b.WriteString("\n")
		}
	} else if entry.Stage.ResultMessageID != "" {
		b.WriteString("  (article unavailable)\n")
	}

	if m.verboseOn && len(entry.VerboseIDs) > 0 {
		fmt.Fprintf(&b, "  verbose: %s\n", strings.Join(entry.VerboseIDs, ", "))
	}

	return b.String()
}

// indentLines prefixes every line of s with prefix. Preserves blank
// lines (prefixed too, so a rendered paragraph keeps its left margin).
func indentLines(s, prefix string) string {
	if s == "" {
		return ""
	}
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		lines[i] = prefix + l
	}
	return strings.Join(lines, "\n")
}

// formatTimestamp renders a StartedAt time for the entry header. Zero
// times render as "—" so columns aren't visually blank.
func formatTimestamp(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.Format("15:04:05")
}

// sortEntries orders entries for display. The RunStore.StageHistory
// contract returns records "ordered by StartedAt descending" (most
// recent first); the diagnostic view wants the opposite — the natural
// reading order is chronological, top to bottom — so we reverse in
// place. Ties on StartedAt fall back to (Stage, GateIndex) for stable
// output across different stages stamped in the same second; two
// retries within the same (Stage, GateIndex) bucket resolve via
// EndedAt (serial dispatches: dispatch N ends before dispatch N+1
// starts), so the operator sees attempts in the same order the
// verdict binder in bindVerdictsToStages walks them.
func sortEntries(entries []DiagnosticEntry) {
	sort.SliceStable(entries, func(i, j int) bool {
		a, b := entries[i].Stage, entries[j].Stage
		if !a.StartedAt.Equal(b.StartedAt) {
			return a.StartedAt.Before(b.StartedAt)
		}
		if a.Stage != b.Stage {
			return string(a.Stage) < string(b.Stage)
		}
		if a.GateIndex != b.GateIndex {
			return a.GateIndex < b.GateIndex
		}
		// Same (Stage, GateIndex, StartedAt) — two retries collapsed by
		// timestamp precision. EndedAt disambiguates: completed before
		// in-flight, and among completed the earlier EndedAt came first.
		az, bz := a.EndedAt.IsZero(), b.EndedAt.IsZero()
		if az != bz {
			return !az
		}
		if !az {
			return a.EndedAt.Before(b.EndedAt)
		}
		return false
	})
}

// FetchDiagnosticCmd runs the data-retrieval engine in a background
// goroutine and returns a DiagnosticFetchedMsg. dial may be nil, in
// which case the fetcher skips NNTP enrichment and returns a
// RunStore-only view. A nil store is rejected at the fetch body —
// the overlay will never call FetchDiagnosticCmd without one.
//
// The fetch runs on a bounded context (fetchDiagnosticTimeout) so a
// wedged substrate can't hang the TUI. Cancellation propagates
// through both the store and the NNTP client so an in-flight dial
// is aborted promptly.
func FetchDiagnosticCmd(store broker.RunStore, dial DiagnosticNNTPDialer, runID string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), fetchDiagnosticTimeout)
		defer cancel()
		return fetchDiagnostic(ctx, store, dial, runID)
	}
}

// fetchDiagnostic is the extracted fetch body. Order of operations:
//
//  1. Get the run record. ErrRunNotFound short-circuits with a
//     dedicated error so the view renders the "no longer tracked"
//     message.
//  2. Get the stage history. Failure is reported but the run record
//     is still returned so the title line has context.
//  3. Pull every verdict for the run (chronological) and bind each
//     one to the stage dispatch that produced it. Using
//     GateVerdict per stage would attribute a retry-cycle's final
//     PASS to the original FAIL attempt, because GateVerdict
//     collapses to "latest per (stage, gate) tuple"; binding
//     chronologically within each tuple preserves the retry chain.
//  4. For each stage, fetch the result article from NNTP (if a
//     dialer is available) and discover verbose-output children via
//     XHDR. Per-stage errors are swallowed — a single missing
//     article shouldn't wipe out the whole chain; the view renders
//     "(article unavailable)" for the affected entry.
//  5. Sort the entries chronologically so the view reads top-down.
//
// The NNTP connection is reused across all article + XHDR calls for
// the run so we pay dial latency once, not per stage. It's closed
// before returning regardless of error state.
func fetchDiagnostic(ctx context.Context, store broker.RunStore, dial DiagnosticNNTPDialer, runID string) DiagnosticFetchedMsg {
	if store == nil {
		return DiagnosticFetchedMsg{Err: fmt.Errorf("no run store configured")}
	}
	run, err := store.Get(ctx, runID)
	if err != nil {
		if errors.Is(err, broker.ErrRunNotFound) {
			return DiagnosticFetchedMsg{Err: err}
		}
		return DiagnosticFetchedMsg{Err: fmt.Errorf("get run: %w", err)}
	}
	stages, err := store.StageHistory(ctx, runID)
	if err != nil {
		return DiagnosticFetchedMsg{Record: DiagnosticRun{Run: run}, Err: fmt.Errorf("stage history: %w", err)}
	}

	// Pull every verdict the store has for this run. A failure here is
	// non-fatal: we can still render stage rows, just without the
	// verdict column. Log at info so operators see the degradation in
	// the log overlay rather than silently getting a verdict-less view.
	allVerdicts, verdictsErr := store.RunVerdicts(ctx, runID)
	if verdictsErr != nil {
		slog.Info("diagnostic fetch: RunVerdicts failed; proceeding without verdicts",
			"run_id", runID,
			"err", verdictsErr,
		)
		allVerdicts = nil
	}
	verdictByStage := bindVerdictsToStages(stages, allVerdicts)

	// Dial once per fetch. A nil dialer (no NNTP addr configured) or
	// a dial failure both degrade to RunStore-only — the view still
	// renders the chain, just without article bodies. Logged at info
	// so operators can see in the log overlay why bodies are missing.
	var client DiagnosticNNTPClient
	if dial != nil {
		c, dialErr := dial(ctx)
		switch {
		case dialErr != nil:
			slog.Info("diagnostic fetch: NNTP dial failed, degrading to store-only view",
				"run_id", runID,
				"err", dialErr,
			)
		case c == nil:
			// A misbehaving dialer that returns (nil, nil) would panic
			// on the defer below; degrade to store-only rather than
			// crashing the TUI.
			slog.Info("diagnostic fetch: NNTP dialer returned nil client with nil error, degrading to store-only view",
				"run_id", runID,
			)
		default:
			client = c
			defer client.Close() //nolint:errcheck // best-effort cleanup
		}
	}

	entries := make([]DiagnosticEntry, 0, len(stages))
	for _, s := range stages {
		entry := DiagnosticEntry{Stage: s}

		if v, ok := verdictByStage[stageIdentity(s)]; ok {
			entry.Verdict = v
			entry.HasVerdict = true
		}

		if client != nil && s.ResultMessageID != "" {
			enrichEntryFromNNTP(ctx, client, run.TicketID, &entry)
		}

		entries = append(entries, entry)
	}
	sortEntries(entries)

	return DiagnosticFetchedMsg{Record: DiagnosticRun{Run: run, Entries: entries}}
}

// stageBucketKey identifies a single (Stage, GateIndex) tuple. Used to
// group stage dispatches and verdicts into parallel chronological
// sequences so the binder can zip them 1:1.
type stageBucketKey struct {
	stage     protocol.Stage
	gateIndex int
}

// bindVerdictsToStages attaches each verdict to the stage dispatch
// that produced it. Within each (Stage, GateIndex) bucket, the i-th
// verdict (by RecordedAt) binds to the i-th dispatch (by StartedAt) —
// this mirrors how the broker emits them: a dispatch exits, the gate
// records a verdict, the next retry starts, and so on.
//
// Using a plain GateVerdict lookup per stage would collapse all
// retries to the latest verdict, which is exactly the bug the
// diagnostic viewer exists to surface. We pay one sort per bucket
// instead, keyed on two small tuples — cost is negligible for any
// real run length.
//
// Returns a map keyed by stageIdentity(s) so the caller can look up
// each StageRecord's verdict without re-computing bucket positions.
// Stages whose bucket has no verdict (non-gate stages, or retries
// that haven't recorded a verdict yet) simply won't appear in the
// returned map.
func bindVerdictsToStages(stages []broker.StageRecord, verdicts []broker.Verdict) map[string]broker.Verdict {
	if len(stages) == 0 || len(verdicts) == 0 {
		return map[string]broker.Verdict{}
	}

	// Bucket verdicts by (Stage, GateIndex), chronological within each
	// bucket. RunVerdicts is documented to return ascending RecordedAt
	// already — the sort is belt-and-suspenders against a store impl
	// that forgets (and gives the stub freedom to feed verdicts in any
	// order).
	byBucket := make(map[stageBucketKey][]broker.Verdict)
	for _, v := range verdicts {
		k := stageBucketKey{stage: v.Stage, gateIndex: v.GateIndex}
		byBucket[k] = append(byBucket[k], v)
	}
	for k, q := range byBucket {
		sort.SliceStable(q, func(i, j int) bool {
			return q[i].RecordedAt.Before(q[j].RecordedAt)
		})
		byBucket[k] = q
	}

	// Walk stages in chronological dispatch order so the i-th dispatch
	// gets the i-th verdict. StageHistory returns newest-first, so we
	// copy-and-sort rather than mutate the caller's slice.
	//
	// Tiebreaker: within a (Stage, GateIndex) bucket, dispatches are
	// strictly serial — dispatch N must end before dispatch N+1 starts.
	// Timestamps are persisted at second precision, so two retries that
	// complete fast can share StartedAt; without a tiebreaker the
	// stable sort would preserve StageHistory's newest-first order and
	// bind the wrong verdict to the wrong retry. EndedAt is the
	// invariant-backed disambiguator:
	//   - completed-vs-in-flight: zero EndedAt means the dispatch is
	//     still running, which must be the latest in its bucket.
	//   - both completed: earlier EndedAt = earlier dispatch.
	//   - both in-flight (both zero): ambiguous and should not occur
	//     for a serial bucket; leave stable order and let the data
	//     speak for itself.
	chrono := make([]broker.StageRecord, len(stages))
	copy(chrono, stages)
	sort.SliceStable(chrono, func(i, j int) bool {
		a, b := chrono[i], chrono[j]
		if !a.StartedAt.Equal(b.StartedAt) {
			return a.StartedAt.Before(b.StartedAt)
		}
		az, bz := a.EndedAt.IsZero(), b.EndedAt.IsZero()
		if az != bz {
			// Completed (non-zero) sorts before in-flight (zero).
			return !az
		}
		if !az {
			return a.EndedAt.Before(b.EndedAt)
		}
		return false
	})

	out := make(map[string]broker.Verdict, len(stages))
	for _, s := range chrono {
		k := stageBucketKey{stage: s.Stage, gateIndex: s.GateIndex}
		q := byBucket[k]
		if len(q) == 0 {
			continue
		}
		out[stageIdentity(s)] = q[0]
		byBucket[k] = q[1:]
	}
	return out
}

// stageIdentity returns a key that uniquely identifies a single stage
// dispatch within a run. ResultMessageID is unique per dispatch when
// set (the broker allocates a fresh slot per dispatch); we fall back
// to (Stage|GateIndex|StartedAt-unixnano) for stages that never posted
// an article — pre-NNTP error paths can record a StageRecord with an
// empty ResultMessageID, and two such rows in the same bucket would
// otherwise collide in the verdict map.
func stageIdentity(s broker.StageRecord) string {
	if s.ResultMessageID != "" {
		return s.ResultMessageID
	}
	return fmt.Sprintf("%s|%d|%d", s.Stage, s.GateIndex, s.StartedAt.UnixNano())
}

// enrichEntryFromNNTP fetches the stage's result article and discovers
// verbose-log children via XHDR, populating entry.Article,
// entry.HasArticle, and entry.VerboseIDs.
//
// Errors are logged at info (operator-visible via the log overlay) but
// not returned — a single missing article must not poison the whole
// chain. The caller is expected to check HasArticle when rendering.
//
// Verbose children are discovered by selecting the verbose newsgroup
// for the stage's repo and scanning X-Honeycomb-Parent for entries
// that reference the stage's result Message-ID. We can't know the
// repo from the StageRecord alone — it's derived from the fetched
// article's Repo header, so the verbose lookup only fires when the
// primary fetch succeeded.
func enrichEntryFromNNTP(ctx context.Context, client DiagnosticNNTPClient, ticketID string, entry *DiagnosticEntry) {
	raw, err := client.ArticleByID(entry.Stage.ResultMessageID)
	if err != nil {
		slog.Info("diagnostic fetch: article unavailable",
			"stage", string(entry.Stage.Stage),
			"message_id", entry.Stage.ResultMessageID,
			"err", err,
		)
		return
	}
	art, err := protocol.ParseArticle(raw)
	if err != nil {
		slog.Info("diagnostic fetch: article parse failed",
			"stage", string(entry.Stage.Stage),
			"message_id", entry.Stage.ResultMessageID,
			"err", err,
		)
		return
	}
	entry.Article = art
	entry.HasArticle = true

	if art.Repo == "" {
		// Without a repo we can't resolve the verbose newsgroup.
		// That's not an error per se — older runs may predate verbose
		// capture — but there's nothing more to do here.
		return
	}

	// Context cancellation is possible between the article fetch and
	// the XHDR sweep; bail fast so we don't issue a doomed command
	// against a shutting-down client.
	if err := ctx.Err(); err != nil {
		return
	}

	group := protocol.VerboseNewsgroup(art.Repo, entry.Stage.Stage)
	if _, _, _, err := client.Group(group); err != nil {
		// Leafnode returns 411 when the group is absent — older runs
		// with verbose disabled simply have no group. Info-log so the
		// operator can see the discovery attempt in the log overlay.
		slog.Info("diagnostic fetch: verbose group unavailable",
			"group", group,
			"ticket", ticketID,
			"err", err,
		)
		return
	}
	hits, err := client.XHDR(protocol.HeaderParent, "1-")
	if err != nil {
		slog.Info("diagnostic fetch: XHDR failed",
			"header", protocol.HeaderParent,
			"group", group,
			"err", err,
		)
		return
	}
	// Each hit is "<article-num> <parent-message-id>". The value we
	// match against is the stage's result ID — articles whose parent
	// is this stage are its verbose logs. We still need the children's
	// own Message-IDs, so do a second XHDR pass on Message-ID for
	// exactly the matching article numbers.
	var matchingNums []int
	for _, h := range hits {
		if h.Value == entry.Stage.ResultMessageID {
			matchingNums = append(matchingNums, h.ArticleNum)
		}
	}
	if len(matchingNums) == 0 {
		return
	}
	// Collect Message-IDs. We issue one XHDR per range rather than per
	// article to amortize the round trip; in practice verbose children
	// are contiguous (posted in-sequence during the stage run) so a
	// single range suffices.
	msgIDEntries, err := client.XHDR("Message-ID", xhdrRangeFor(matchingNums))
	if err != nil {
		slog.Info("diagnostic fetch: XHDR Message-ID failed",
			"group", group,
			"err", err,
		)
		return
	}
	// Match article numbers against our matchingNums filter — the
	// range may include non-matching articles that happened to fall
	// between two matches, so filter before appending.
	wanted := make(map[int]struct{}, len(matchingNums))
	for _, n := range matchingNums {
		wanted[n] = struct{}{}
	}
	for _, m := range msgIDEntries {
		if _, ok := wanted[m.ArticleNum]; !ok {
			continue
		}
		entry.VerboseIDs = append(entry.VerboseIDs, m.Value)
	}
}

// xhdrRangeFor returns the smallest single range "lo-hi" that covers
// every number in nums. We assume nums is non-empty; callers check
// that upstream. Using a single range trades a few irrelevant articles
// in the response for one round trip instead of N, which is the right
// tradeoff for chains of 1-10 verbose entries.
func xhdrRangeFor(nums []int) string {
	lo, hi := nums[0], nums[0]
	for _, n := range nums[1:] {
		if n < lo {
			lo = n
		}
		if n > hi {
			hi = n
		}
	}
	if lo == hi {
		return fmt.Sprintf("%d", lo)
	}
	return fmt.Sprintf("%d-%d", lo, hi)
}
