// Package overlay — detail.go implements the Diagnostic Run Viewer, a
// read-only overlay that reconstructs the execution flow of a historical
// pipeline run from RunStore + NNTP. See DiagnosticModel for the MVU
// contract and FetchDiagnosticCmd for the data-retrieval entry point.
package overlay

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/chat"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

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
//   - Esc:     dismiss overlay.
//   - j/k/↑/↓: viewport scroll (line-at-a-time).
//   - g/G:     top / bottom.
//   - n/p:     next / previous stage.
//   - v:       toggle verbose-log placeholder expansion.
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
		}
		return m, nil
	case "p":
		if m.focusIdx > 0 {
			m.focusIdx--
			m.rebuildContent()
		}
		return m, nil
	case "v":
		m.verboseOn = !m.verboseOn
		m.rebuildContent()
		return m, nil
	case "j", "down", "k", "up", "pgdown", "pgup":
		var cmd tea.Cmd
		m.viewport, cmd = m.viewport.Update(msg)
		return m, cmd
	}
	return m, nil
}

// View renders the panel: title + run summary, viewport, and a hint
// line, wrapped in the shared PanelBorderStyle. Matches the LogsModel
// and HistoryModel visual contract so all three overlays share a
// consistent chrome.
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

	return style.PanelBorderStyle.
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
		" j/k=scroll  g/G=top/bottom  n/p=stage  v=verbose(%s)  Esc=close",
		verbose,
	)
}

// rebuildContent re-renders the viewport body from the current record
// + focus + verbose state. The full body is assembled into a single
// string and handed to the viewport — glamour markdown is pre-rendered
// per entry so scrolling doesn't re-invoke the renderer.
//
// The function is a no-op when the record hasn't loaded; View() picks
// up the pre-load placeholder directly from m.loaded instead of
// building an empty viewport body.
func (m *DiagnosticModel) rebuildContent() {
	if !m.loaded || len(m.record.Entries) == 0 {
		return
	}

	var buf strings.Builder
	for i, entry := range m.record.Entries {
		if i > 0 {
			buf.WriteString("\n")
		}
		buf.WriteString(m.renderEntry(i, entry))
	}
	m.viewport.SetContent(buf.String())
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

	focusMark := ""
	if idx == m.focusIdx {
		focusMark = "  ◀ focus"
	}
	fmt.Fprintf(&b, "── %s[gate=%d] @ %s%s\n",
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
// output: multiple stages stamped in the same second (common during
// tests) still render deterministically.
func sortEntries(entries []DiagnosticEntry) {
	sort.SliceStable(entries, func(i, j int) bool {
		ti, tj := entries[i].Stage.StartedAt, entries[j].Stage.StartedAt
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		if entries[i].Stage.Stage != entries[j].Stage.Stage {
			return string(entries[i].Stage.Stage) < string(entries[j].Stage.Stage)
		}
		return entries[i].Stage.GateIndex < entries[j].Stage.GateIndex
	})
}

// FetchDiagnosticCmd is a placeholder that returns a zero-valued
// DiagnosticFetchedMsg. Phase 3 wires this to the real data-retrieval
// engine (RunStore + NNTP); landing the scaffolding in Phase 2 lets us
// verify the overlay lifecycle (open/close, keybinds, size) before
// plumbing the async fetch.
//
// The context parameter is accepted here so Phase 3's implementation
// doesn't need to change the command's signature — callers can already
// pass a cancellation context today.
func FetchDiagnosticCmd(store broker.RunStore, runID string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), fetchDiagnosticTimeout)
		defer cancel()
		return fetchDiagnostic(ctx, store, runID)
	}
}

// fetchDiagnostic is the extracted fetch body so Phase 3 can swap it
// with a richer implementation (adding NNTP traversal) without
// touching FetchDiagnosticCmd. In Phase 2 it only pulls the run
// record + stage history so the overlay has something to render.
func fetchDiagnostic(ctx context.Context, store broker.RunStore, runID string) DiagnosticFetchedMsg {
	if store == nil {
		return DiagnosticFetchedMsg{Err: fmt.Errorf("no run store configured")}
	}
	run, err := store.Get(ctx, runID)
	if err != nil {
		// ErrRunNotFound is surfaced with the zero record so the view
		// can render a friendlier "no longer tracked" message. Other
		// errors bubble unchanged.
		if errors.Is(err, broker.ErrRunNotFound) {
			return DiagnosticFetchedMsg{Err: err}
		}
		return DiagnosticFetchedMsg{Err: fmt.Errorf("get run: %w", err)}
	}
	stages, err := store.StageHistory(ctx, runID)
	if err != nil {
		return DiagnosticFetchedMsg{Record: DiagnosticRun{Run: run}, Err: fmt.Errorf("stage history: %w", err)}
	}

	entries := make([]DiagnosticEntry, 0, len(stages))
	for _, s := range stages {
		entry := DiagnosticEntry{Stage: s}
		verdict, verdictErr := store.GateVerdict(ctx, runID, s.Stage, s.GateIndex)
		if verdictErr == nil {
			entry.Verdict = verdict
			entry.HasVerdict = true
		}
		// Article fetch is deferred to Phase 3 when the NNTP client
		// lands on the model. Leaving HasArticle false here makes the
		// Phase 2 view render the "(article unavailable)" stub, which
		// is correct and honest about the state of the pipeline.
		entries = append(entries, entry)
	}
	sortEntries(entries)

	return DiagnosticFetchedMsg{Record: DiagnosticRun{Run: run, Entries: entries}}
}
