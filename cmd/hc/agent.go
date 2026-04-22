package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/spf13/cobra"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/defaults"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

var (
	agentGate bool
)

// Dial function indirection so tests can substitute in-memory fakes (via
// net.Pipe) without opening real TCP listeners. Keeping this as a
// package-level var is deliberate: the alternative — threading a dialer
// argument through every helper — would pollute a lot of call sites for a
// test-only concern.
//
// Production code leaves it at its default. Tests override it in a
// t.Cleanup-guarded block so the process-global state is restored between
// tests.
var (
	dialNNTP = func(addr string) (*nntp.Client, error) { return nntp.Dial(addr) }
)

// openaiHTTPClient, when non-nil, is installed on the openai-go client so
// tests can intercept chat completion requests without binding an httptest
// server. Nil means the openai-go default transport is used.
var openaiHTTPClient option.HTTPClient

var agentCmd = &cobra.Command{
	Use:    "agent <assignment-message-id>",
	Short:  "Execute a pipeline stage or gate assignment",
	Hidden: true, // Internal use by the broker
	Args:   cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return runAgent(cmd.Context(), args[0], agentGate)
	},
}

func init() {
	agentCmd.Flags().BoolVar(&agentGate, "gate", false, "run as a gate: exit non-zero unless output contains an explicit VERDICT: PASS/APPROVED")
	rootCmd.AddCommand(agentCmd)
}

// errGateRejected is returned when the gate output does not contain an explicit
// VERDICT: PASS/APPROVED, including missing, empty, or unrecognized verdicts.
var errGateRejected = fmt.Errorf("gate verdict: rejected")

func runAgent(ctx context.Context, assignmentMsgID string, gate bool) error {
	// Resolve substrate addresses from config cascade.
	cfg, err := config.Resolve()
	if err != nil {
		return fmt.Errorf("resolve config: %w", err)
	}
	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)

	// 1. Fetch assignment article from NNTP.
	assignment, err := fetchArticle(nntpAddr, assignmentMsgID)
	if err != nil {
		return fmt.Errorf("fetch assignment: %w", err)
	}

	runID := assignment.RunID
	ticketID := assignment.TicketID
	stage := assignment.Stage
	repo := assignment.Repo
	parentMsgID := assignment.Parent
	promptPath := assignment.Prompt
	resultID := assignment.ResultID
	branch := assignment.Branch
	model := assignment.Model
	endpoint := assignment.Endpoint

	if resultID == "" {
		resultID = protocol.NewMessageID()
	}

	// 2. Fetch input from parent article if one exists.
	input, err := fetchInput(nntpAddr, parentMsgID)
	if err != nil {
		return fmt.Errorf("fetch input: %w", err)
	}

	// 2a. If there's feedback from a prior rejection (backward routing),
	// fetch it and prepend to the input so the runner sees both.
	feedbackMsgID := assignment.Feedback
	if feedbackMsgID != "" {
		feedback, fbErr := fetchInput(nntpAddr, feedbackMsgID)
		if fbErr != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to fetch feedback %s: %v\n", feedbackMsgID, fbErr)
		} else if strings.TrimSpace(feedback) != "" {
			input = "## Review Feedback\n\nThe previous attempt was reviewed and rejected. Address the following feedback:\n\n" + feedback + "\n\n---\n\n" + input
		}
	}

	// 2a'. For the review stage (not its gate), pre-run golangci-lint in
	// this cwd (the implement worktree) and prepend the output as a
	// `## Pre-Lint Results` section. Running lint in-process here — rather
	// than asking the review LLM to shell out to golangci-lint — makes the
	// invocation deterministic across every runner. Codex, Claude, Gemini,
	// and Ollama each spawn their own subshell with their own env shaping
	// before any tool call the LLM requests, and that asymmetry was
	// causing `golangci-lint run ./...` to silently fail with
	// "no go files to analyze" for the full review population (see
	// hc-zwj).
	if stage == protocol.StageReview && !gate {
		if section := preLintReview(ctx); section != "" {
			input = section + input
		}
	}

	// 2b. Fail fast if a parent exists but produced no content.
	// An empty parent body means the prior stage completed without output,
	// which would cause this stage to run blind.
	if parentMsgID != "" && strings.TrimSpace(input) == "" {
		msg := "prior stage produced empty output"
		postResult(nntpAddr, resultID, runID, ticketID, stage, repo, parentMsgID, branch, model, "Stage failed: "+msg, protocol.StatusFailed) //nolint:errcheck
		return fmt.Errorf("%s (parent %s)", msg, parentMsgID)
	}

	// 3. Verify prompt exists (on disk or embedded).
	if promptPath == "" {
		return fmt.Errorf("assignment has no prompt path")
	}
	if strings.HasPrefix(promptPath, "embedded://") {
		name := strings.TrimPrefix(promptPath, "embedded://")
		// fs.Stat rather than FS.Open so we don't leak a file handle for a
		// presence check.
		if _, err := fs.Stat(defaults.FS, "prompts/"+name); err != nil {
			return fmt.Errorf("embedded prompt %s not found: %w", name, err)
		}
	} else if _, err := os.Stat(promptPath); err != nil {
		return fmt.Errorf("prompt %s: %w", promptPath, err)
	}

	// 4. Resolve runner from assignment.
	runner := assignment.Runner
	if runner == "" {
		return fmt.Errorf("assignment has no runner")
	}

	// 5. Call runner.
	var output string
	var verboseOutput string
	if runner == "openai" {
		result, oerr := callOpenAI(ctx, endpoint, model, promptPath, input)
		if oerr != nil {
			postResult(nntpAddr, resultID, runID, ticketID, stage, repo, parentMsgID, branch, model, "Stage failed: "+oerr.Error(), protocol.StatusFailed) //nolint:errcheck
			return fmt.Errorf("runner %s: %w", runner, oerr)
		}
		verboseOutput = result
		output = stripHookNoise(result)
	} else {
		cmd, cleanup, cerr := buildAgentCommand(ctx, runner, model, promptPath, input)
		if cerr != nil {
			postResult(nntpAddr, resultID, runID, ticketID, stage, repo, parentMsgID, branch, model, "Stage failed: "+cerr.Error(), protocol.StatusFailed) //nolint:errcheck
			return fmt.Errorf("build command: %w", cerr)
		}
		// Cleanup must run on both success and failure paths so any
		// staged temp prompt (e.g. for claude's --system-prompt-file) is
		// removed once the subprocess has finished reading it.
		defer cleanup()

		if assignment.Verbose {
			// Capture stdout and stderr into SEPARATE buffers. This is the
			// critical invariant: the primary stage artifact must be built
			// from stdout alone, because stripHookNoise is a line filter —
			// not a stream separator — and arbitrary stderr text (runner
			// diagnostics, panics, chain-of-thought traces) would leak
			// into the canonical stage output if we merged streams first.
			//
			// The verbose article gets both streams composed together so
			// operators still see the complete subprocess trace when
			// debugging. buildAgentCommand wires cmd.Stderr to os.Stderr
			// for live pass-through; replacing it with a buffer means we
			// lose real-time stderr streaming during capture — that's the
			// trade-off for having a durable verbose artifact.
			var stdoutBuf, stderrBuf bytes.Buffer
			cmd.Stdout = &stdoutBuf
			cmd.Stderr = &stderrBuf
			cerr := cmd.Run()
			stdoutStr := stdoutBuf.String()
			stderrStr := stderrBuf.String()
			verboseOutput = composeVerboseOutput(stdoutStr, stderrStr)
			if cerr != nil {
				// Failure is the case verbose capture is most useful for,
				// so emit the verbose article even when the runner died.
				// The primary failure article carries only the error; the
				// raw output lives in the linked verbose article.
				postResult(nntpAddr, resultID, runID, ticketID, stage, repo, parentMsgID, branch, model, "Stage failed: "+cerr.Error(), protocol.StatusFailed) //nolint:errcheck
				if strings.TrimSpace(verboseOutput) != "" {
					verboseID := protocol.NewMessageID()
					if verr := postVerbose(nntpAddr, verboseID, runID, ticketID, stage, repo, resultID, branch, model, verboseOutput); verr != nil {
						fmt.Fprintf(os.Stderr, "warning: failed to post verbose output: %v\n", verr)
					}
				}
				return fmt.Errorf("runner %s: %w", runner, cerr)
			}
			// Primary body comes from stdout alone so stderr content
			// cannot contaminate the canonical stage artifact.
			output = stripHookNoise(stdoutStr)
		} else {
			out, cerr := cmd.Output()
			if cerr != nil {
				postResult(nntpAddr, resultID, runID, ticketID, stage, repo, parentMsgID, branch, model, "Stage failed: "+cerr.Error(), protocol.StatusFailed) //nolint:errcheck
				return fmt.Errorf("runner %s: %w", runner, cerr)
			}
			output = stripHookNoise(string(out))
		}
	}

	// 6. In gate mode, parse the output for a verdict before posting.
	status := protocol.StatusComplete
	if gate {
		if verdictFailed(output) {
			status = protocol.StatusFailed
		}
	}

	// 7. Post result.
	if err := postResult(nntpAddr, resultID, runID, ticketID, stage, repo, parentMsgID, branch, model, output, status); err != nil {
		return fmt.Errorf("post result: %w", err)
	}

	// 8. Optionally post verbose output.
	if assignment.Verbose && strings.TrimSpace(verboseOutput) != "" {
		verboseID := protocol.NewMessageID()
		if err := postVerbose(nntpAddr, verboseID, runID, ticketID, stage, repo, resultID, branch, model, verboseOutput); err != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to post verbose output: %v\n", err)
		}
	}

	if status == protocol.StatusFailed {
		return errGateRejected
	}

	return nil
}

// Production defaults for preLintReview. Held as package-level vars so
// tests can substitute fakes without requiring a real golangci-lint binary
// or sitting through a two-minute deadline to exercise the timeout path.
var (
	// lintCommand builds the golangci-lint invocation. Tests swap in
	// shell scripts via exec.CommandContext to exercise each branch.
	lintCommand = func(ctx context.Context) *exec.Cmd {
		return exec.CommandContext(ctx, "golangci-lint", "run", "./...")
	}
	// lintTimeout caps the linter's wall-clock runtime. Shrunk by tests
	// to exercise the timeout path without blocking the suite.
	lintTimeout = 2 * time.Minute
	// lintOutputCap is the maximum number of bytes of linter output that
	// are included verbatim in the Pre-Lint Results section. Anything
	// past the cap is replaced with a visible truncation marker so a
	// noisy repo can't balloon the review agent's input (and the API
	// bill that goes with it).
	lintOutputCap = 64 * 1024 // 64 KiB
)

// preLintReview runs golangci-lint in the current working directory (the
// review stage's worktree, set by the broker's process manager) and
// returns a markdown-formatted `## Pre-Lint Results` section ready to
// prepend to the review agent's stdin.
//
// Returns the empty string when `go.mod` is genuinely absent (non-Go
// project — the review prompt treats an absent section as `Status:
// skipped`). Other stat errors (permission denied, transient IO) are
// reported as `Status: unavailable` with the stat error so operators can
// tell them apart from a skipped non-Go run.
//
// Capped at lintTimeout so a misbehaving linter can't wedge the review
// stage. Context-deadline, parent-cancel, a missing binary, and a
// non-zero lint exit are each reported as distinct statuses so the
// review agent's Lint Results reflects the actual failure mode rather
// than collapsing everything into "unavailable".
//
// Linter output beyond lintOutputCap bytes is replaced with a truncation
// marker so large repos don't balloon the review agent's input.
func preLintReview(ctx context.Context) string {
	if _, err := os.Stat("go.mod"); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ""
		}
		return formatPreLintSection("unavailable", fmt.Sprintf("failed to stat go.mod: %v", err))
	}

	lintCtx, cancel := context.WithTimeout(ctx, lintTimeout)
	defer cancel()

	out, runErr := lintCommand(lintCtx).CombinedOutput()
	captured := truncateLintOutput(out, lintOutputCap)

	var status, findings string
	switch {
	case errors.Is(lintCtx.Err(), context.DeadlineExceeded):
		status = "timeout"
		findings = fmt.Sprintf("golangci-lint exceeded %s timeout\n\n%s", lintTimeout, strings.TrimSpace(captured))
	case errors.Is(lintCtx.Err(), context.Canceled):
		status = "canceled"
		findings = fmt.Sprintf("golangci-lint canceled before completion: %v\n\n%s", lintCtx.Err(), strings.TrimSpace(captured))
	case runErr != nil:
		// golangci-lint exits non-zero when it finds issues — that's the
		// "fail" case with real findings on stdout. Exec errors (binary
		// missing, permission denied, etc.) surface as non-ExitError
		// types and are reported as "unavailable" so the operator can
		// tell the difference from an ordinary lint failure.
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			status = "fail"
			findings = strings.TrimSpace(captured)
			if findings == "" {
				findings = fmt.Sprintf("golangci-lint exited non-zero with no output: %v", runErr)
			}
		} else {
			status = "unavailable"
			findings = fmt.Sprintf("failed to invoke golangci-lint: %v", runErr)
		}
	default:
		status = "pass"
		findings = strings.TrimSpace(captured)
		if findings == "" {
			findings = "No issues."
		}
	}

	return formatPreLintSection(status, findings)
}

// formatPreLintSection produces the canonical `## Pre-Lint Results` block
// the review prompt expects to consume.
func formatPreLintSection(status, findings string) string {
	return fmt.Sprintf("## Pre-Lint Results\n\n- Command: `golangci-lint run ./...`\n- Status: %s\n- Findings:\n\n```\n%s\n```\n\n---\n\n", status, findings)
}

// truncateLintOutput returns out unchanged if its length is within cap;
// otherwise returns the first cap bytes followed by an explicit marker
// that names the number of bytes omitted. cap <= 0 disables truncation.
func truncateLintOutput(out []byte, cap int) string {
	if cap <= 0 || len(out) <= cap {
		return string(out)
	}
	omitted := len(out) - cap
	return string(out[:cap]) + fmt.Sprintf("\n\n... [truncated: lint output exceeded %d bytes, %d bytes omitted] ...\n", cap, omitted)
}

func postVerbose(nntpAddr, verboseMsgID, runID, ticketID string, stage protocol.Stage, repo, primaryMsgID, branch, model, body string) error {
	article := protocol.Article{
		From:       fmt.Sprintf("hc-agent-%s@%s", stage, protocol.MessageIDDomain),
		Newsgroups: protocol.VerboseNewsgroup(repo, stage),
		Subject:    fmt.Sprintf("[%s] %s verbose", stage, runID),
		MessageID:  verboseMsgID,
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      stage,
		RunID:      runID,
		TicketID:   ticketID,
		Status:     protocol.StatusComplete,
		Parent:     primaryMsgID, // link to primary
		Repo:       repo,
		Branch:     branch,
		Model:      model,
		Body:       body,
	}

	formatted, err := protocol.FormatArticle(article)
	if err != nil {
		return fmt.Errorf("format article: %w", err)
	}

	nc, err := dialNNTP(nntpAddr)
	if err != nil {
		return fmt.Errorf("nntp connect: %w", err)
	}
	defer nc.Close() //nolint:errcheck

	if err := nc.Post(formatted); err != nil {
		return fmt.Errorf("nntp post: %w", err)
	}

	return nil
}

// verdictFailed scans the output for a VERDICT line. Fail-secure: returns true
// (failed) unless at least one explicit PASS/PASSED/APPROVED is found with no
// failures. Missing verdict, empty verdict after colon, and unrecognized verdict
// words are all treated as failures.
func verdictFailed(output string) bool {
	lines := strings.Split(output, "\n")
	foundPass := false
	// markdownWrappers are the characters we tolerate before the
	// VERDICT: marker on a real verdict line: Claude and friends
	// frequently emit "**VERDICT: PASS**" or "`VERDICT: PASS`", and a
	// leading blockquote "> VERDICT: PASS" is possible too. We tolerate
	// these but NOT prose prefixes like "the " — the distinguishing
	// feature of a real verdict line is that it starts with formatting
	// or the marker itself, not with words.
	const markdownWrappers = "`*_~#> "
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		upper := strings.ToUpper(trimmed)

		// A real verdict line STARTS with "VERDICT:" after any
		// leading markdown wrappers are stripped. Matching "VERDICT:"
		// anywhere in a line is incorrect and overly strict: a spec
		// that discusses verdict handling in prose (e.g. a ticket
		// about the review prompt) will mention "VERDICT:" in
		// passing, and a substring match would treat that mention as
		// a second verdict with unrecognized content and fail the
		// gate despite a genuine "VERDICT: PASS" footer.
		// protocol.Verdict in internal/protocol/message.go uses
		// HasPrefix for the same reason.
		unwrapped := strings.TrimLeft(upper, markdownWrappers)
		if !strings.HasPrefix(unwrapped, "VERDICT:") {
			continue
		}

		// Extract everything after "VERDICT:".
		verdictPart := strings.TrimSpace(unwrapped[len("VERDICT:"):])
		if verdictPart == "" {
			// A marker with no content is an unknown state, thus a failure.
			return true
		}

		// Use the first word as the verdict, stripping any surrounding
		// punctuation (backticks, asterisks, etc.) from markdown formatting.
		verdict := stripPunctuation(strings.Fields(verdictPart)[0])
		switch verdict {
		case "PASS", "PASSED", "APPROVED":
			foundPass = true
		case "FAIL", "FAILED", "REJECT", "REJECTED":
			// Any explicit failure results in immediate rejection.
			return true
		default:
			// Any unrecognized verdict is a fail-secure rejection.
			return true
		}
	}

	// Only pass if we found at least one recognized success word
	// and no failures (which would have returned true above).
	return !foundPass
}

// stripPunctuation removes leading/trailing non-letter characters from a word.
// Handles markdown formatting like backticks, asterisks, and brackets around
// verdict words (e.g. "`PASS`" → "PASS", "**FAIL**" → "FAIL").
func stripPunctuation(s string) string {
	start, end := 0, len(s)
	for start < end && !isLetter(s[start]) {
		start++
	}
	for end > start && !isLetter(s[end-1]) {
		end--
	}
	return s[start:end]
}

func isLetter(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

// hookNoisePrefixes are stdout lines emitted by runner hook systems (e.g.
// Gemini's SessionEnd hooks) that should not appear in stage output articles.
var hookNoisePrefixes = []string{
	"Created execution plan for ",
	"Expanding hook command: ",
	"Hook execution for ",
	"Hook error: ",
	"Executing hook: ",
	"Loading hook context...",
	"Finished hook execution",
	"[HOOK]",
	"[bootloader]",
	"I will begin by loading my dispositional state from my soul",
	"Checking coordination for new messages",
	"Reading private topic index",
	"No new coordination messages",
	"No private threads with this counterpart",
	"Loaded private topic index",
}

// isMarkdownHeader returns true if the line is a markdown heading (1-6 '#'
// followed by a space). This avoids false positives on shebangs, #include, etc.
func isMarkdownHeader(line string) bool {
	for i := 0; i < len(line) && i < 6; i++ {
		if line[i] != '#' {
			return i > 0 && i < len(line) && line[i] == ' '
		}
	}
	return false
}

// isVerdictLine returns true if the line contains a VERDICT: marker.
// These are pipeline control lines that must survive noise stripping.
func isVerdictLine(line string) bool {
	return strings.Contains(strings.ToUpper(strings.TrimSpace(line)), "VERDICT:")
}

// stripHookNoise removes runner hook diagnostic lines, conversational preambles,
// and <hook_context> XML blocks from captured output. It identifies the start of
// structured content (like a markdown header or VERDICT line) and trims everything
// before it. If no structured start is found, it falls back to removing known
// noisy prefixes.
func stripHookNoise(output string) string {
	lines := strings.Split(output, "\n")

	// Try to find the start of structured content (a markdown header or verdict).
	contentStartIndex := -1
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if isMarkdownHeader(trimmed) || isVerdictLine(trimmed) {
			contentStartIndex = i
			break
		}
	}

	var relevantLines []string
	if contentStartIndex != -1 {
		// If a header is found, start from there.
		relevantLines = lines[contentStartIndex:]
	} else {
		// Otherwise, use all lines (fallback to old behavior).
		relevantLines = lines
	}

	clean := make([]string, 0, len(relevantLines))
	inHookContext := false
	for _, line := range relevantLines {
		trimmed := strings.TrimSpace(line)

		// Always skip <hook_context> blocks.
		if strings.HasPrefix(trimmed, "<hook_context>") {
			inHookContext = true
		}
		if inHookContext {
			if strings.HasSuffix(trimmed, "</hook_context>") {
				inHookContext = false
			}
			continue
		}

		// Strip known noisy prefixes. This is useful for trailing noise even
		// when we've found the content start, and for the fallback case.
		skip := false
		for _, prefix := range hookNoisePrefixes {
			if strings.HasPrefix(trimmed, prefix) {
				skip = true
				break
			}
		}

		if !skip {
			clean = append(clean, line)
		}
	}

	return strings.TrimRight(strings.Join(clean, "\n"), "\r\n")
}

// composeVerboseOutput joins captured stdout and stderr into a single
// verbose-article body with an explicit section marker between them.
// The marker lets a human (or a later tool) tell where the subprocess's
// stdout ended and its stderr began — something the flat merge
// performed by exec.Cmd.CombinedOutput does not preserve.
//
// When either stream is empty, the marker is omitted so the output
// stays clean. A trailing newline is inserted between stdout and the
// marker when stdout doesn't already end in one, so the marker always
// starts on its own line.
func composeVerboseOutput(stdout, stderr string) string {
	if strings.TrimSpace(stderr) == "" {
		return stdout
	}
	if strings.TrimSpace(stdout) == "" {
		return "--- stderr ---\n" + stderr
	}
	var sb strings.Builder
	sb.WriteString(stdout)
	if !strings.HasSuffix(stdout, "\n") {
		sb.WriteString("\n")
	}
	sb.WriteString("--- stderr ---\n")
	sb.WriteString(stderr)
	return sb.String()
}

// readPrompt handles reading a prompt from either the filesystem or the
// embedded defaults.
func readPrompt(path string) ([]byte, error) {
	if strings.HasPrefix(path, "embedded://") {
		name := strings.TrimPrefix(path, "embedded://")
		return defaults.FS.ReadFile("prompts/" + name)
	}
	return os.ReadFile(path)
}

// noopCleanup is a zero-cost cleanup used when a runner has no temporary
// resources to reclaim. Returned (rather than a nil func) so callers can
// always defer cleanup() without a nil check.
var noopCleanup = func() {}

// buildAgentCommand constructs an exec.Cmd for the given runner with the
// prompt and input wired appropriately. Each runner has its own invocation
// pattern. The returned cleanup function must be called after the command
// exits (success or failure) to release any temporary files staged for the
// runner; it is a no-op for runners that don't need staging. Callers should
// `defer cleanup()` immediately after a successful build.
func buildAgentCommand(ctx context.Context, runner, model, promptPath, input string) (*exec.Cmd, func(), error) {
	switch runner {
	case "claude":
		finalPath := promptPath
		cleanup := noopCleanup
		if strings.HasPrefix(promptPath, "embedded://") {
			tmp, err := os.CreateTemp("", "hc-prompt-*.md")
			if err != nil {
				return nil, noopCleanup, fmt.Errorf("create temp prompt: %w", err)
			}
			content, rerr := readPrompt(promptPath)
			if rerr != nil {
				tmp.Close()           //nolint:errcheck
				os.Remove(tmp.Name()) //nolint:errcheck
				return nil, noopCleanup, fmt.Errorf("read prompt for %s (%s): %w", runner, promptPath, rerr)
			}
			if _, werr := tmp.Write(content); werr != nil {
				tmp.Close()           //nolint:errcheck
				os.Remove(tmp.Name()) //nolint:errcheck
				return nil, noopCleanup, fmt.Errorf("write temp prompt: %w", werr)
			}
			if cerr := tmp.Close(); cerr != nil {
				os.Remove(tmp.Name()) //nolint:errcheck
				return nil, noopCleanup, fmt.Errorf("close temp prompt: %w", cerr)
			}
			finalPath = tmp.Name()
			// Capture the name for cleanup; the caller must invoke this
			// after the command finishes so the temp file lives long enough
			// for claude to read it via --system-prompt-file.
			tmpName := finalPath
			cleanup = func() { os.Remove(tmpName) } //nolint:errcheck
		}
		// Claude reads the prompt file itself via --system-prompt-file.
		args := []string{
			"-p",
			"--system-prompt-file", finalPath,
			"--dangerously-skip-permissions",
		}
		if model != "" {
			args = append(args, "--model", model)
		}
		cmd := exec.CommandContext(ctx, "claude", args...)
		cmd.Stdin = strings.NewReader(input)
		cmd.Stderr = os.Stderr
		return cmd, cleanup, nil

	case "gemini":
		prompt, err := readPrompt(promptPath)
		if err != nil {
			return nil, noopCleanup, fmt.Errorf("read prompt for gemini: %w", err)
		}
		combined := string(prompt) + "\n\n" + input
		args := []string{"--yolo"}
		if model != "" {
			args = append(args, "--model", model)
		}
		cmd := exec.CommandContext(ctx, "gemini", args...)
		cmd.Stdin = strings.NewReader(combined)
		cmd.Stderr = os.Stderr
		return cmd, noopCleanup, nil

	case "codex":
		prompt, err := readPrompt(promptPath)
		if err != nil {
			return nil, noopCleanup, fmt.Errorf("read prompt for codex: %w", err)
		}
		combined := string(prompt) + "\n\n" + input
		args := []string{"exec"}
		if model != "" {
			args = append(args, "--model", model)
		}
		cmd := exec.CommandContext(ctx, "codex", args...)
		cmd.Stdin = strings.NewReader(combined)
		cmd.Stderr = os.Stderr
		return cmd, noopCleanup, nil

	case "ollama":
		prompt, err := readPrompt(promptPath)
		if err != nil {
			return nil, noopCleanup, fmt.Errorf("read prompt for ollama: %w", err)
		}
		combined := string(prompt) + "\n\n" + input
		if model == "" {
			return nil, noopCleanup, fmt.Errorf("ollama runner requires a model")
		}
		args := []string{"run", model}
		cmd := exec.CommandContext(ctx, "ollama", args...)
		cmd.Stdin = strings.NewReader(combined)
		cmd.Stderr = os.Stderr
		return cmd, noopCleanup, nil

	default:
		return nil, noopCleanup, fmt.Errorf("unsupported runner: %s", runner)
	}
}

// callOpenAI sends a chat completion request to an OpenAI-compatible API endpoint.
// This covers LM Studio, Ollama (API mode), vllm, and any other server that
// implements the /v1/chat/completions endpoint.
func callOpenAI(ctx context.Context, endpoint, model, promptPath, input string) (string, error) {
	if endpoint == "" {
		return "", fmt.Errorf("openai runner requires an endpoint (set endpoint in pipeline.toml)")
	}
	if model == "" {
		return "", fmt.Errorf("openai runner requires a model")
	}

	prompt, err := readPrompt(promptPath)
	if err != nil {
		return "", fmt.Errorf("read prompt for openai: %w", err)
	}

	apiKey := os.Getenv("HONEYCOMB_OPENAI_API_KEY")
	if apiKey == "" {
		apiKey = "unused"
	}

	opts := []option.RequestOption{
		option.WithAPIKey(apiKey),
		option.WithBaseURL(endpoint),
	}
	if openaiHTTPClient != nil {
		opts = append(opts, option.WithHTTPClient(openaiHTTPClient))
	}
	client := openai.NewClient(opts...)

	completion, err := client.Chat.Completions.New(ctx, openai.ChatCompletionNewParams{
		Model: model,
		Messages: []openai.ChatCompletionMessageParamUnion{
			openai.SystemMessage(string(prompt)),
			openai.UserMessage(input),
		},
	})
	if err != nil {
		return "", fmt.Errorf("openai chat completion: %w", err)
	}

	if len(completion.Choices) == 0 {
		return "", fmt.Errorf("openai returned no choices")
	}
	return completion.Choices[0].Message.Content, nil
}

func fetchArticle(nntpAddr, msgID string) (protocol.Article, error) {
	nc, err := dialNNTP(nntpAddr)
	if err != nil {
		return protocol.Article{}, err
	}
	defer nc.Close() //nolint:errcheck

	raw, err := nc.ArticleByID(msgID)
	if err != nil {
		return protocol.Article{}, err
	}

	return protocol.ParseArticle(raw)
}

func fetchInput(nntpAddr, parentMsgID string) (string, error) {
	if parentMsgID == "" {
		return "", nil
	}

	article, err := fetchArticle(nntpAddr, parentMsgID)
	if err != nil {
		return "", err
	}

	return article.Body, nil
}

// buildResultArticle assembles the protocol.Article an agent posts for a
// stage or gate result. Split out of postResult so unit tests can assert
// the wire-level contract (in particular: that gate-result bodies with a
// CATEGORIES: line surface X-Honeycomb-Gate-Categories on the header,
// and that compound-stage bodies with a KNOWLEDGE_TYPE: line surface
// X-Honeycomb-Knowledge-Type on the header) without needing an NNTP
// server.
//
// Categories are parsed from the body via protocol.ParseCategoriesFromBody;
// non-gate / passing bodies simply have no CATEGORIES line and the
// returned article has Categories == nil. The broker's routing evaluator
// reads Categories on the fetched article to match gate_category: rules —
// without this parse, categories stay trapped in the markdown body and
// structural failures fall through to the generic exit:nonzero rule.
//
// KnowledgeType is parsed from the body via
// protocol.ParseKnowledgeTypeFromBody but ONLY for the compound stage.
// This is the producer side of the typed-knowledge contract: the
// compound prompt emits `KNOWLEDGE_TYPE: Pattern|Trap|ArchitecturalTruth`
// at the top of each knowledge article, the builder lifts the first such
// line onto Article.KnowledgeType, and FormatArticle writes the
// X-Honeycomb-Knowledge-Type header. Non-compound stages never set
// the header — a refine or review article that happens to contain the
// token shouldn't be mis-classified as knowledge. Unknown values (e.g.
// a model that invented "Insight") are silently dropped by
// ParseKnowledgeTypeFromBody and leave KnowledgeType empty rather than
// smuggling a bogus tag onto the wire.
func buildResultArticle(msgID, runID, ticketID string, stage protocol.Stage, repo, parentMsgID, branch, model, body string, status protocol.Status) protocol.Article {
	var knowledgeType string
	if stage == protocol.StageCompound {
		knowledgeType = protocol.ParseKnowledgeTypeFromBody(body)
	}
	return protocol.Article{
		From:          fmt.Sprintf("hc-agent-%s@%s", stage, protocol.MessageIDDomain),
		Newsgroups:    protocol.Newsgroup(repo, stage),
		Subject:       fmt.Sprintf("[%s] %s %s", stage, runID, status),
		MessageID:     msgID,
		Date:          time.Now().Format(time.RFC1123Z),
		Stage:         stage,
		RunID:         runID,
		TicketID:      ticketID,
		Status:        status,
		Parent:        parentMsgID,
		Repo:          repo,
		Branch:        branch,
		Model:         model,
		Categories:    protocol.ParseCategoriesFromBody(body),
		KnowledgeType: knowledgeType,
		Body:          body,
	}
}

func postResult(nntpAddr, msgID, runID, ticketID string, stage protocol.Stage, repo, parentMsgID, branch, model, body string, status protocol.Status) error {
	article := buildResultArticle(msgID, runID, ticketID, stage, repo, parentMsgID, branch, model, body, status)

	formatted, err := protocol.FormatArticle(article)
	if err != nil {
		return fmt.Errorf("format article: %w", err)
	}

	nc, err := dialNNTP(nntpAddr)
	if err != nil {
		return fmt.Errorf("nntp connect: %w", err)
	}
	defer nc.Close() //nolint:errcheck

	if err := nc.Post(formatted); err != nil {
		return fmt.Errorf("nntp post: %w", err)
	}

	return nil
}
