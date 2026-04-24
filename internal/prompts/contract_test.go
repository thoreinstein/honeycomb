// Package prompts hosts the prompt sentinel linter.
//
// The Honeycomb pipeline routes work between LLM-driven stages by handing
// structured text from a producer prompt (e.g. refine.md) to an enforcer
// prompt that parses or reviews it (e.g. refine-review.md). The contract
// between those two prompts is vocabulary: section headers, verdict
// strings, category names. When one side renames a section or drops a
// verdict label and the other side does not, the contract drifts silently
// and the pipeline starts routing on bad signals.
//
// This file is the tripwire. For every registered producer/enforcer pair
// it verifies that each declared sentinel appears in BOTH files. Either
// update both prompts together or this test fails at commit-time.
package prompts

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/theappiary/honeycomb/internal/defaults"
)

// Sentinel is a piece of vocabulary — a section header, verdict string,
// category name, or concept word — that the producer and enforcer must
// agree on.
//
// CaseInsensitive matches concept-level vocabulary that appears as a
// formatted header in the producer (e.g. "### Goal") and as prose in the
// enforcer (e.g. "No clear goal"). Leave it false for structural markers
// the LLM emits verbatim, such as "VERDICT: PASS".
type Sentinel struct {
	Token           string
	CaseInsensitive bool
}

// PromptPair declares a producer → enforcer relationship. Every Sentinel
// listed for the pair must appear as a substring in both the Producer and
// the Enforcer file.
type PromptPair struct {
	// Name is used as the subtest name; keep it short and slug-like.
	Name string
	// Producer is the stage that writes the structured output
	// (e.g. "refine.md").
	Producer string
	// Enforcer is the stage that parses / reviews / acts on the producer's
	// output (e.g. "refine-review.md").
	Enforcer string
	// Sentinels enumerate the shared vocabulary that must stay in sync.
	Sentinels []Sentinel
}

// registry is the set of prompt pairs whose vocabulary the pipeline relies
// on. Adding a new stage handoff to this list opts it into sentinel
// validation. Removing an entry is how you declare a pair uncoupled.
var registry = []PromptPair{
	{
		Name:     "refine",
		Producer: "refine.md",
		Enforcer: "refine-review.md",
		Sentinels: []Sentinel{
			// The refinement review validates a spec by its conceptual
			// sections. The producer writes these as "### Goal" /
			// "### Requirements" / etc.; the enforcer references them in
			// prose ("No clear goal", "primary requirements", ...). Match
			// case-insensitively so either form counts.
			{Token: "goal", CaseInsensitive: true},
			{Token: "requirements", CaseInsensitive: true},
			{Token: "constraints", CaseInsensitive: true},
			{Token: "acceptance criteria", CaseInsensitive: true},
		},
	},
	{
		Name:     "review",
		Producer: "review.md",
		Enforcer: "review-gate.md",
		Sentinels: []Sentinel{
			// Verdict and category labels are structural — the review gate
			// parses them verbatim. Case-sensitive match is correct here:
			// "verdict: pass" would be a protocol violation downstream.
			{Token: "VERDICT: PASS"},
			{Token: "VERDICT: FAIL"},
			{Token: "CATEGORIES:"},
			{Token: "### Deferred concerns"},
			// The five review dimensions are the core contract the gate
			// audits. Drift on any of these silently skips a dimension.
			{Token: "Correctness"},
			{Token: "Security"},
			{Token: "Performance"},
			{Token: "Style"},
			{Token: "Test Coverage"},
		},
	},
	{
		Name:     "analyze-implement",
		Producer: "analyze.md",
		Enforcer: "implement.md",
		Sentinels: []Sentinel{
			// The implement prompt opens by describing what it receives
			// from analyze: "summary, architecture, files to create/modify,
			// build sequence with ordered phases, risks, and testing
			// strategy." If analyze renames one of its sections, the
			// implementer's mental model of its input goes stale. Match
			// case-insensitively to allow header / prose variants.
			{Token: "summary", CaseInsensitive: true},
			{Token: "architecture", CaseInsensitive: true},
			{Token: "build sequence", CaseInsensitive: true},
			{Token: "risks", CaseInsensitive: true},
			{Token: "testing strategy", CaseInsensitive: true},
			{Token: "decisions", CaseInsensitive: true},
		},
	},
	// Note: the implement.md output contract (### Summary first, no
	// preamble) cannot be expressed as a producer/enforcer sentinel pair
	// — loadPrompt always prefers the local override when present, so a
	// self-pair would silently load the same file twice. See
	// TestImplementOutputContract and TestImplementPromptParity below for
	// the real enforcement.
}

// loadPrompt reads the named prompt, preferring the repository's
// .honeycomb/prompts/ override and falling back to the embedded defaults.
// This mirrors Honeycomb's runtime resolution: local wins, embedded
// backstops for agents running outside a configured repo.
func loadPrompt(t *testing.T, name string) string {
	t.Helper()

	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locate repo root: %v", err)
	}

	localPath := filepath.Join(repoRoot, ".honeycomb", "prompts", name)
	data, err := os.ReadFile(localPath)
	switch {
	case err == nil:
		return string(data)
	case errorsIsNotExist(err):
		// fall through to embedded default
	default:
		t.Fatalf("read %s: %v", localPath, err)
	}

	// embed.FS uses forward-slash separators regardless of host OS.
	embeddedPath := "prompts/" + name
	data, err = defaults.FS.ReadFile(embeddedPath)
	if err != nil {
		t.Fatalf("read embedded %s: %v", embeddedPath, err)
	}
	return string(data)
}

// errorsIsNotExist wraps os.IsNotExist so the switch above reads cleanly.
// os.IsNotExist handles the wrapped PathError fs.ErrNotExist correctly on
// every supported platform.
func errorsIsNotExist(err error) bool { return os.IsNotExist(err) }

// findRepoRoot walks up from the current working directory until it finds
// a go.mod file. Tests run from the package directory
// (internal/prompts/), so we need to climb up to locate
// .honeycomb/prompts/ relative to the repo root rather than assuming a
// fixed depth.
func findRepoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("getwd: %w", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found above %s", dir)
		}
		dir = parent
	}
}

// containsSentinel reports whether haystack contains the sentinel as a
// substring, folding case when the sentinel asks for it.
func containsSentinel(haystack string, s Sentinel) bool {
	if s.CaseInsensitive {
		return strings.Contains(strings.ToLower(haystack), strings.ToLower(s.Token))
	}
	return strings.Contains(haystack, s.Token)
}

// TestPromptSentinels asserts that every registered producer/enforcer pair
// shares the vocabulary the downstream stage depends on. A failure here
// means one prompt was edited without updating its counterpart, and the
// pipeline contract has drifted.
//
// To fix a failure: locate the sentinel in the file that still has it,
// then either restore the vocabulary in the other file or update the
// sentinel token in the registry to match the intentional rename — AND
// update the complementary file to match. Never silence this test by
// deleting a sentinel unilaterally.
func TestPromptSentinels(t *testing.T) {
	for _, pair := range registry {
		t.Run(pair.Name, func(t *testing.T) {
			producer := loadPrompt(t, pair.Producer)
			enforcer := loadPrompt(t, pair.Enforcer)

			for _, sentinel := range pair.Sentinels {
				label := sentinel.Token
				if sentinel.CaseInsensitive {
					label += " (case-insensitive)"
				}
				if !containsSentinel(producer, sentinel) {
					t.Errorf(
						"pair %q: producer %q is missing sentinel %q — "+
							"enforcer %q expects this vocabulary. "+
							"Update both files together or adjust the registry.",
						pair.Name, pair.Producer, label, pair.Enforcer,
					)
				}
				if !containsSentinel(enforcer, sentinel) {
					t.Errorf(
						"pair %q: enforcer %q is missing sentinel %q — "+
							"producer %q emits this vocabulary. "+
							"Update both files together or adjust the registry.",
						pair.Name, pair.Enforcer, label, pair.Producer,
					)
				}
			}
		})
	}
}

// firstHeadingInOutput returns the first H3 heading (a line beginning
// with "### ") that appears inside the "## Output" section of a markdown
// document. The Output section starts at the line "## Output" and ends at
// the next H2 heading or end-of-file. Returns the heading text (including
// the leading "### ") and true on success; ("", false) when no Output
// section exists or it contains no H3 headings.
//
// This is the structural primitive the implement.md tests rely on:
// substring presence is not enough, because a future edit could keep the
// "### Summary" string in the file while moving it below another section.
// Identifying the FIRST H3 inside the Output section catches that drift.
func firstHeadingInOutput(content string) (string, bool) {
	// Normalise CRLF → LF up front so the heading checks below see
	// clean line text on Windows checkouts. Without this, splitting on
	// "\n" leaves a trailing "\r" on every line and `line == "## Output"`
	// / `strings.HasPrefix(line, "### ")` silently miss the section.
	content = strings.ReplaceAll(content, "\r\n", "\n")

	inOutput := false
	for _, line := range strings.Split(content, "\n") {
		// Don't trim the line itself — we want to recognise H2/H3
		// markers anchored at the start of the line, the way markdown
		// renderers do.
		switch {
		case line == "## Output":
			inOutput = true
		case inOutput && strings.HasPrefix(line, "## "):
			// Hit the next H2 — Output section is over without an H3.
			return "", false
		case inOutput && strings.HasPrefix(line, "### "):
			return line, true
		}
	}
	return "", false
}

// loadImplementSources reads both implementations of the implement prompt
// — the embedded default and the in-repo override — without going through
// loadPrompt (which always prefers the local override and would mask
// divergence). Both must exist; this is honeycomb's own repo, where the
// invariant is that the local override mirrors the default it ships.
func loadImplementSources(t *testing.T) map[string][]byte {
	t.Helper()

	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locate repo root: %v", err)
	}

	localPath := filepath.Join(repoRoot, ".honeycomb", "prompts", "implement.md")
	local, err := os.ReadFile(localPath)
	if err != nil {
		t.Fatalf("read local override %s: %v", localPath, err)
	}

	embedded, err := defaults.FS.ReadFile("prompts/implement.md")
	if err != nil {
		t.Fatalf("read embedded default prompts/implement.md: %v", err)
	}

	return map[string][]byte{
		"local override (.honeycomb/prompts/implement.md)":          local,
		"embedded default (internal/defaults/prompts/implement.md)": embedded,
	}
}

// TestImplementOutputContract enforces the structural invariants of the
// Implement stage's output contract on BOTH the in-repo override and the
// embedded default. The contract:
//
//  1. The first H3 heading inside the "## Output" section must be
//     "### Summary". The implement stage's first prose line is used as
//     the PR title by the auto-opener; pushing Summary below another
//     section silently degrades PR titles.
//  2. The "no preamble" guideline (with its "PR title" rationale) must
//     be present somewhere in the file. This is what tells the agent not
//     to emit "**Command:**" / "**Action:**" headers above the structured
//     output.
//
// The test runs against both files independently — drift in either is a
// failure on its own, even if the two files happen to agree.
func TestImplementOutputContract(t *testing.T) {
	const wantFirstHeading = "### Summary"
	requiredTokens := []string{
		"### Summary",
		"no preamble",
		"PR title",
	}

	for label, content := range loadImplementSources(t) {
		t.Run(label, func(t *testing.T) {
			text := string(content)

			heading, ok := firstHeadingInOutput(text)
			if !ok {
				t.Fatalf("%s: no H3 heading found inside the '## Output' section "+
					"— the structured output contract is missing or malformed.",
					label)
			}
			if heading != wantFirstHeading {
				t.Errorf("%s: first H3 inside '## Output' = %q, want %q. "+
					"The PR auto-opener uses the first prose line as the PR "+
					"title; '%s' must remain the leading section.",
					label, heading, wantFirstHeading, wantFirstHeading)
			}

			for _, tok := range requiredTokens {
				if !strings.Contains(text, tok) {
					t.Errorf("%s: missing required token %q. The no-preamble "+
						"guideline that protects PR titles must stay in the "+
						"prompt.", label, tok)
				}
			}
		})
	}
}

// TestImplementPromptParity verifies that the in-repo override and the
// embedded default for implement.md carry identical content. Without
// this check, divergence between the two slips past
// TestImplementOutputContract (which scores each source independently)
// and past TestPromptSentinels (which loadPrompt routes to the local
// override only). Honeycomb's own repo runs this prompt through both
// code paths — they must agree.
//
// Parity is line-ending-insensitive: CRLF and LF are collapsed to LF
// on both sides before the comparison. A Windows checkout with
// core.autocrlf=true rewrites text files to CRLF in the working tree
// while `go:embed` preserves whatever the committed bytes were, so a
// raw bytes.Equal would report drift on Windows even when the prompts
// are semantically identical. Normalising here keeps the invariant
// local and stable without reaching for a repo-wide .gitattributes
// until that's actually needed for other files.
//
// If a deliberate divergence is ever needed, this test should be replaced
// with a more granular structural comparison rather than silently relaxed.
func TestImplementPromptParity(t *testing.T) {
	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locate repo root: %v", err)
	}

	localPath := filepath.Join(repoRoot, ".honeycomb", "prompts", "implement.md")
	local, err := os.ReadFile(localPath)
	if err != nil {
		t.Fatalf("read %s: %v", localPath, err)
	}

	embedded, err := defaults.FS.ReadFile("prompts/implement.md")
	if err != nil {
		t.Fatalf("read embedded prompts/implement.md: %v", err)
	}

	localNorm := bytes.ReplaceAll(local, []byte("\r\n"), []byte("\n"))
	embeddedNorm := bytes.ReplaceAll(embedded, []byte("\r\n"), []byte("\n"))

	if !bytes.Equal(localNorm, embeddedNorm) {
		t.Fatalf("implement.md drift: %s differs from the embedded default "+
			"at internal/defaults/prompts/implement.md (LF-normalised sizes: "+
			"local=%d, embedded=%d). Re-sync the two files; honeycomb's own "+
			"pipeline loads the local override while shipped binaries use "+
			"the embedded copy, and they must stay in lockstep.",
			localPath, len(localNorm), len(embeddedNorm))
	}
}

// TestContainsSentinel guards the matcher itself — the test above is only
// as trustworthy as its primitive. Table-driven per the project
// convention (testify is imported elsewhere but unneeded here; the
// standard library keeps this file dependency-free).
func TestContainsSentinel(t *testing.T) {
	cases := []struct {
		name     string
		haystack string
		sentinel Sentinel
		want     bool
	}{
		{
			name:     "case-sensitive hit",
			haystack: "VERDICT: PASS\n",
			sentinel: Sentinel{Token: "VERDICT: PASS"},
			want:     true,
		},
		{
			name:     "case-sensitive miss on case-fold",
			haystack: "verdict: pass\n",
			sentinel: Sentinel{Token: "VERDICT: PASS"},
			want:     false,
		},
		{
			name:     "case-insensitive hit despite different case",
			haystack: "### Goal\nsome prose\n",
			sentinel: Sentinel{Token: "goal", CaseInsensitive: true},
			want:     true,
		},
		{
			name:     "case-insensitive miss when absent",
			haystack: "### Objective\nsome prose\n",
			sentinel: Sentinel{Token: "goal", CaseInsensitive: true},
			want:     false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := containsSentinel(tc.haystack, tc.sentinel); got != tc.want {
				t.Errorf("containsSentinel(%q, %+v) = %v, want %v",
					tc.haystack, tc.sentinel, got, tc.want)
			}
		})
	}
}
