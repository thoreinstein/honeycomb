package broker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	hclog "github.com/theappiary/honeycomb/internal/log"

	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/worktree"
)

// NNTPPoster posts articles to the NNTP substrate.
// Returns the message-ID on success.
type NNTPPoster interface {
	Post(ctx context.Context, article string) (string, error)
}

// StageCommand returns the command and args to run for a given stage and task.
// The default returns ["echo", "<stage>-<taskID>"] for testing.
type StageCommand func(stage protocol.Stage, taskID string) (string, []string)

// DefaultStageCommand returns a placeholder echo command.
func DefaultStageCommand(stage protocol.Stage, taskID string) (string, []string) {
	return "echo", []string{string(stage) + "-" + taskID}
}

// GateCommand returns the command and args to run for a gate review.
// Returns ("", nil) if the stage has no gate (auto-approve).
type GateCommand func(stage protocol.Stage, taskID string) (string, []string)

// DefaultGateCommand returns no command (auto-approve all gates).
func DefaultGateCommand(_ protocol.Stage, _ string) (string, []string) {
	return "", nil
}

// RouteEvaluator evaluates deterministic routing rules for a failed stage.
// Returns the target stage and reason if a rule matched, or matched=false
// to fall through to the coordinator LLM.
type RouteEvaluator interface {
	Evaluate(stage protocol.Stage, exitCode int) (target protocol.Stage, reason string, matched bool)
}

// SubstrateConfig holds substrate connection addresses for stage env vars.
type SubstrateConfig struct {
	NNTPAddr   string
	IRCAddr    string
	IRCChannel string
	Repo       string
}

// Broker is the core event loop that wires the task state machine to the
// process manager. It reacts to process exits and drives tasks through
// their pipeline stages.
type Broker struct {
	mu              sync.RWMutex
	procMgr         *process.Manager
	tasks           map[string]*task.Task // keyed by task ID
	procs           map[string]string     // process name → task ID
	stages          []protocol.Stage
	entry           protocol.Stage                    // starting stage
	successors      map[protocol.Stage]protocol.Stage // on_success DAG edges
	stageCmd        StageCommand
	gateCmd         GateCommand
	store           RunStore
	coord           coordinator.Coordinator     // optional LLM routing on failure
	evaluator       RouteEvaluator              // optional deterministic routing rules
	submitCh        chan struct{}               // signals Run to dispatch newly queued tasks
	failed          int                         // count of tasks that reached FAILED state
	worktreeStages  map[protocol.Stage]bool     // stages with worktree = true
	worktreeMgr     *worktree.Manager           // optional worktree manager
	worktrees       map[string]string           // taskID → worktree branch (for cleanup)
	substrateConfig SubstrateConfig             // substrate connection addresses for stage env vars
	poster          NNTPPoster                  // optional NNTP poster for initial task articles
	maxRetries      func(protocol.Stage) int    // optional: max gate retries per stage
	gateResultIDs   map[string]string           // taskID → pre-generated result message-ID for current gate
	stageResultIDs  map[string]string           // taskID → pre-generated result message-ID for current stage
	stageRunner     func(protocol.Stage) string // resolves runner name per stage
	stagePrompt     func(protocol.Stage) string // resolves prompt path per stage
	gatePrompt      func(protocol.Stage) string // resolves gate prompt path per stage
}

// NewBroker creates a broker with the given process manager and pipeline stages.
// Panics if stages is empty — a pipeline must have at least one stage.
func NewBroker(procMgr *process.Manager, stages []protocol.Stage) *Broker {
	if len(stages) == 0 {
		panic("broker: stages cannot be empty")
	}
	return &Broker{
		procMgr:        procMgr,
		tasks:          make(map[string]*task.Task),
		procs:          make(map[string]string),
		stages:         append([]protocol.Stage(nil), stages...),
		entry:          stages[0],
		stageCmd:       DefaultStageCommand,
		gateCmd:        DefaultGateCommand,
		store:          &NoopRunStore{},
		submitCh:       make(chan struct{}, 1),
		worktrees:      make(map[string]string),
		gateResultIDs:  make(map[string]string),
		stageResultIDs: make(map[string]string),
	}
}

// WithStageCommand sets a custom stage command function (for testing).
func (b *Broker) WithStageCommand(fn StageCommand) *Broker {
	b.stageCmd = fn
	return b
}

// WithGateCommand sets a custom gate command function.
func (b *Broker) WithGateCommand(fn GateCommand) *Broker {
	b.gateCmd = fn
	return b
}

// WithCoordinator sets the coordinator used for LLM-driven failure routing.
func (b *Broker) WithCoordinator(c coordinator.Coordinator) *Broker {
	b.coord = c
	return b
}

// WithEntry sets the starting stage for new tasks.
// Panics if entry is not in the broker's stages list.
func (b *Broker) WithEntry(entry protocol.Stage) *Broker {
	for _, s := range b.stages {
		if s == entry {
			b.entry = entry
			return b
		}
	}
	panic(fmt.Sprintf("broker: entry stage %q not in stages", entry))
}

// WithSuccessors sets the DAG edge map for stage advancement.
// Each key maps to its on_success target. Stages not in the map are terminal.
// The map is defensively copied.
func (b *Broker) WithSuccessors(successors map[protocol.Stage]protocol.Stage) *Broker {
	if successors != nil {
		b.successors = make(map[protocol.Stage]protocol.Stage, len(successors))
		for k, v := range successors {
			b.successors[k] = v
		}
	}
	return b
}

// WithRunStore sets the RunStore used to persist pipeline run state.
// Passing nil falls back to NoopRunStore.
func (b *Broker) WithRunStore(store RunStore) *Broker {
	if store == nil {
		store = &NoopRunStore{}
	}
	b.store = store
	return b
}

// WithRouteEvaluator sets the deterministic routing rules evaluator.
// When set, routing rules are tried before the coordinator LLM on stage failure.
func (b *Broker) WithRouteEvaluator(eval RouteEvaluator) *Broker {
	b.evaluator = eval
	return b
}

// WithWorktreeStages sets the map of stages that require worktree isolation.
// The map is defensively copied.
func (b *Broker) WithWorktreeStages(stages map[protocol.Stage]bool) *Broker {
	if stages != nil {
		b.worktreeStages = make(map[protocol.Stage]bool, len(stages))
		for k, v := range stages {
			b.worktreeStages[k] = v
		}
	}
	return b
}

// WithWorktreeManager sets the worktree manager used to create and remove git worktrees.
func (b *Broker) WithWorktreeManager(mgr *worktree.Manager) *Broker {
	b.worktreeMgr = mgr
	return b
}

// WithSubstrateAddrs sets the substrate addresses passed to stage processes as env vars.
func (b *Broker) WithSubstrateAddrs(nntpAddr, ircAddr, ircChannel, repo string) *Broker {
	b.substrateConfig = SubstrateConfig{
		NNTPAddr:   nntpAddr,
		IRCAddr:    ircAddr,
		IRCChannel: ircChannel,
		Repo:       repo,
	}
	return b
}

// WithNNTPPoster sets the NNTP poster used to post initial task articles.
func (b *Broker) WithNNTPPoster(p NNTPPoster) *Broker {
	b.poster = p
	return b
}

// WithMaxRetries sets the function that returns max retry count per stage.
func (b *Broker) WithMaxRetries(fn func(protocol.Stage) int) *Broker {
	b.maxRetries = fn
	return b
}

// WithStageRunner sets the function that resolves the runner name per stage.
func (b *Broker) WithStageRunner(fn func(protocol.Stage) string) *Broker {
	b.stageRunner = fn
	return b
}

// WithStagePrompt sets the function that resolves the prompt path per stage.
func (b *Broker) WithStagePrompt(fn func(protocol.Stage) string) *Broker {
	b.stagePrompt = fn
	return b
}

// WithGatePrompt sets the function that resolves the gate prompt path per stage.
func (b *Broker) WithGatePrompt(fn func(protocol.Stage) string) *Broker {
	b.gatePrompt = fn
	return b
}

// Submit creates a new task for the given ticket and puts it in QUEUED state.
// Returns the generated task ID.
func (b *Broker) Submit(ctx context.Context, ticketID string) (string, error) {
	taskID := fmt.Sprintf("run-%s", uuid.New().String()[:8])

	t := task.NewTask(taskID, ticketID, b.entry, b.stages, b.successors)

	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "task submitted", hclog.KeyRunID, taskID, hclog.KeyTicketID, ticketID)

	// Post initial NNTP article for the first stage.
	if b.poster != nil && b.substrateConfig.Repo != "" {
		msgID := protocol.NewMessageID()
		article := protocol.Article{
			From:       fmt.Sprintf("broker@%s", protocol.MessageIDDomain),
			Newsgroups: protocol.Newsgroup(b.substrateConfig.Repo, b.entry),
			Subject:    fmt.Sprintf("Task %s: %s", taskID, ticketID),
			MessageID:  msgID,
			Date:       time.Now().Format(time.RFC1123Z),
			Stage:      b.entry,
			RunID:      taskID,
			TicketID:   ticketID,
			Status:     protocol.StatusComplete,
			Repo:       b.substrateConfig.Repo,
			Body:       fmt.Sprintf("# Task\n\nTicket: %s\n", ticketID),
		}

		formatted, err := protocol.FormatArticle(article)
		if err != nil {
			logger.WarnContext(ctx, "failed to format initial article",
				hclog.KeyRunID, taskID, hclog.KeyError, err)
		} else if _, postErr := b.poster.Post(ctx, formatted); postErr != nil {
			logger.WarnContext(ctx, "failed to post initial article",
				hclog.KeyRunID, taskID, hclog.KeyError, postErr)
		} else {
			t.ParentMsgID = msgID
		}
	}

	now := time.Now()
	b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
		RunID:     taskID,
		TicketID:  ticketID,
		State:     t.State,
		Stage:     t.Stage,
		CreatedAt: now,
		UpdatedAt: now,
	})

	b.mu.Lock()
	b.tasks[taskID] = t
	b.mu.Unlock()

	// Signal Run to dispatch the new task. Non-blocking so Submit
	// never stalls if Run isn't listening yet.
	select {
	case b.submitCh <- struct{}{}:
	default:
	}

	return taskID, nil
}

// TaskStatus is a read-only snapshot of a task's current state.
// Contains no shared slices — safe for concurrent access.
type TaskStatus struct {
	ID         string
	TicketID   string
	State      task.State
	Stage      protocol.Stage
	RetryCount int
}

// Tasks returns a snapshot of all in-flight tasks (not yet completed or failed).
// Safe to read from any goroutine without additional locking.
func (b *Broker) Tasks() []TaskStatus {
	b.mu.RLock()
	defer b.mu.RUnlock()

	result := make([]TaskStatus, 0, len(b.tasks))
	for _, t := range b.tasks {
		result = append(result, TaskStatus{
			ID:         t.ID,
			TicketID:   t.TicketID,
			State:      t.State,
			Stage:      t.Stage,
			RetryCount: t.RetryCount,
		})
	}
	return result
}

// Run is the main event loop. Blocks until all tasks reach terminal state
// or ctx is cancelled. Returns an error if any task failed.
func (b *Broker) Run(ctx context.Context) error {
	b.mu.Lock()
	b.failed = 0
	b.mu.Unlock()

	b.dispatchQueued(ctx)

	for {
		b.mu.RLock()
		empty := len(b.tasks) == 0
		failed := b.failed
		b.mu.RUnlock()
		if empty {
			if failed > 0 {
				return fmt.Errorf("%d task(s) failed", failed)
			}
			return nil
		}

		select {
		case event := <-b.procMgr.Events():
			b.handleProcessExit(ctx, event)
		case <-b.submitCh:
			b.dispatchQueued(ctx)
		case <-ctx.Done():
			stopErr := b.procMgr.StopAll()
			b.cleanupWorktrees()
			return stopErr
		}
	}
}

// postAssignment posts an assignment article to NNTP and returns the
// assignment message-ID. Returns an error when no poster is configured.
func (b *Broker) postAssignment(ctx context.Context, t *task.Task) (string, error) {
	// Pre-generate a result message-ID for the stage agent to use.
	resultID := protocol.NewMessageID()
	b.stageResultIDs[t.ID] = resultID

	if b.poster == nil {
		return "", fmt.Errorf("no NNTP poster configured")
	}
	if b.substrateConfig.Repo == "" {
		return "", fmt.Errorf("no repo configured for assignment posting")
	}

	// Resolve runner and prompt for this stage.
	runner := ""
	if b.stageRunner != nil {
		runner = b.stageRunner(t.Stage)
	}
	if runner == "" {
		return "", fmt.Errorf("no runner configured for stage %s", t.Stage)
	}
	prompt := ""
	if b.stagePrompt != nil {
		prompt = b.stagePrompt(t.Stage)
	}
	if prompt == "" {
		return "", fmt.Errorf("no prompt configured for stage %s", t.Stage)
	}

	article := protocol.Article{
		From:       fmt.Sprintf("broker@%s", protocol.MessageIDDomain),
		Newsgroups: protocol.Newsgroup(b.substrateConfig.Repo, t.Stage),
		Subject:    fmt.Sprintf("[%s] %s assigned", t.Stage, t.ID),
		MessageID:  protocol.NewMessageID(),
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      t.Stage,
		RunID:      t.ID,
		TicketID:   t.TicketID,
		Status:     protocol.StatusAssigned,
		Parent:     t.ParentMsgID,
		Repo:       b.substrateConfig.Repo,
		Prompt:     prompt,
		ResultID:   resultID,
		Runner:     runner,
		Body:       "",
	}

	formatted, err := protocol.FormatArticle(article)
	if err != nil {
		return "", fmt.Errorf("format assignment article: %w", err)
	}

	assignmentMsgID, postErr := b.poster.Post(ctx, formatted)
	if postErr != nil {
		return "", fmt.Errorf("post assignment article: %w", postErr)
	}

	return assignmentMsgID, nil
}

// processName returns a unique name for a stage process.
func processName(taskID string, stage protocol.Stage) string {
	return fmt.Sprintf("%s-%s", string(stage), taskID)
}

// gateProcessName returns a unique name for a gate review process.
func gateProcessName(taskID string, stage protocol.Stage) string {
	return fmt.Sprintf("gate-%s-%s", string(stage), taskID)
}

// gateParentMsgID returns the stage's result message-ID for the gate's parent.
// Falls back to the task's current parent if no stage result was recorded
// (e.g., the stage used an explicit command instead of hc-agent).
// dispatchGate handles the gate dispatch logic: validates runner/prompt,
// posts assignment article, and starts the gate process.
func (b *Broker) dispatchGate(ctx context.Context, t *task.Task, cmd string, event process.Event, logger *slog.Logger) {
	resultID := protocol.NewMessageID()
	b.gateResultIDs[t.ID] = resultID

	// Resolve gate runner and prompt.
	gateRunner := ""
	if b.stageRunner != nil {
		gateRunner = b.stageRunner(t.Stage)
	}
	gatePromptPath := ""
	if b.gatePrompt != nil {
		gatePromptPath = b.gatePrompt(t.Stage)
	}

	// Validate: hc-agent gates require both runner and prompt.
	if cmd == "hc-agent" && (gateRunner == "" || gatePromptPath == "") {
		logger.ErrorContext(ctx, "gate missing runner or prompt",
			hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage,
			"runner", gateRunner, "prompt", gatePromptPath)
		event.ExitCode = -1
		delete(b.gateResultIDs, t.ID)
		t.Transition(task.EventGateRejected) //nolint:errcheck
		return
	}

	// Post gate assignment article.
	gateAssignMsgID := ""
	if b.poster != nil && b.substrateConfig.Repo != "" {
		gateArticle := protocol.Article{
			From:       fmt.Sprintf("broker@%s", protocol.MessageIDDomain),
			Newsgroups: protocol.Newsgroup(b.substrateConfig.Repo, t.Stage),
			Subject:    fmt.Sprintf("[%s] %s gate-review", t.Stage, t.ID),
			MessageID:  protocol.NewMessageID(),
			Date:       time.Now().Format(time.RFC1123Z),
			Stage:      t.Stage,
			RunID:      t.ID,
			TicketID:   t.TicketID,
			Status:     protocol.StatusAssigned,
			Parent:     gateParentMsgID(b.stageResultIDs[t.ID], t.ParentMsgID),
			Repo:       b.substrateConfig.Repo,
			Prompt:     gatePromptPath,
			ResultID:   resultID,
			Runner:     gateRunner,
			Body:       "",
		}

		formatted, fmtErr := protocol.FormatArticle(gateArticle)
		if fmtErr == nil {
			if msgID, postErr := b.poster.Post(ctx, formatted); postErr == nil {
				gateAssignMsgID = msgID
			} else {
				logger.ErrorContext(ctx, "gate assignment posting failed",
					hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, postErr)
			}
		} else {
			logger.ErrorContext(ctx, "gate assignment format failed",
				hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, fmtErr)
		}
	}

	// If gate uses hc-agent and assignment posting failed, reject.
	if cmd == "hc-agent" && gateAssignMsgID == "" {
		logger.ErrorContext(ctx, "gate assignment unavailable, rejecting gate",
			hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)
		event.ExitCode = -1
		delete(b.gateResultIDs, t.ID)
		t.Transition(task.EventGateRejected) //nolint:errcheck
		return
	}

	var gateArgs []string
	if gateAssignMsgID != "" {
		gateArgs = []string{gateAssignMsgID}
	}

	gateDir := ""
	if branch, ok := b.worktrees[t.ID]; ok && b.worktreeMgr != nil {
		gateDir = b.worktreeMgr.Path(branch)
	}
	name := gateProcessName(t.ID, t.Stage)
	if err := b.procMgr.Start(ctx, name, nil, gateDir, cmd, gateArgs...); err != nil {
		logger.ErrorContext(ctx, "gate process failed to start",
			hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
		event.ExitCode = -1
		delete(b.gateResultIDs, t.ID)
		t.Transition(task.EventGateRejected) //nolint:errcheck
	} else {
		logger.InfoContext(ctx, "gate review started",
			hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
		b.procs[name] = t.ID
	}
}

func gateParentMsgID(stageResult, taskParent string) string {
	if stageResult != "" {
		return stageResult
	}
	return taskParent
}

// cleanupWorktrees removes all active worktrees. Called during shutdown
// (e.g., context cancellation) to prevent leaked worktrees and branches.
// Uses a fresh context with a timeout since the original may be cancelled.
func (b *Broker) cleanupWorktrees() {
	// Copy and clear the map under lock, then release before running
	// git commands so we don't block other broker operations.
	b.mu.Lock()
	if b.worktreeMgr == nil || len(b.worktrees) == 0 {
		b.mu.Unlock()
		return
	}
	pending := make(map[string]string, len(b.worktrees))
	for k, v := range b.worktrees {
		pending[k] = v
	}
	b.worktrees = make(map[string]string)
	mgr := b.worktreeMgr
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for taskID, branch := range pending {
		if err := mgr.Remove(ctx, branch); err != nil {
			slog.Warn("worktree cleanup on shutdown failed",
				slog.String(hclog.KeyRunID, taskID), slog.Any(hclog.KeyError, err))
		}
	}
}

// dispatchQueued starts processes for all tasks in QUEUED state.
func (b *Broker) dispatchQueued(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()

	logger := hclog.FromContext(ctx)

	for _, t := range b.tasks {
		if t.State != task.StateQueued {
			continue
		}

		name := processName(t.ID, t.Stage)
		cmd, cmdArgs := b.stageCmd(t.Stage, t.ID)

		if err := t.Transition(task.EventStageStarted); err != nil {
			continue
		}

		// For hc-agent stages, post assignment article and pass message-ID as arg.
		// For explicit command stages, pass through configured args unchanged.
		var agentArgs []string
		if cmd == "hc-agent" {
			assignMsgID, assignErr := b.postAssignment(ctx, t)
			if assignErr != nil {
				logger.ErrorContext(ctx, "assignment posting failed",
					hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, assignErr)
				t.Transition(task.EventStageFailed) //nolint:errcheck
				continue
			}
			if assignMsgID == "" {
				logger.ErrorContext(ctx, "assignment posting returned empty message-id",
					hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)
				t.Transition(task.EventStageFailed) //nolint:errcheck
				continue
			}
			agentArgs = []string{assignMsgID}
		} else {
			agentArgs = cmdArgs
		}

		// Worktree handling: reuse existing worktree for this task,
		// create one if this stage requires isolation, or inherit CWD.
		dir := ""
		if branch, ok := b.worktrees[t.ID]; ok && b.worktreeMgr != nil {
			// Task already has a worktree — all subsequent stages use it.
			dir = b.worktreeMgr.Path(branch)
		} else if b.worktreeStages[t.Stage] && b.worktreeMgr != nil {
			// First worktree stage — create it.
			branch := fmt.Sprintf("honeycomb/%s", t.ID)
			wtPath, err := b.worktreeMgr.Create(ctx, branch)
			if err != nil {
				logger.ErrorContext(ctx, "worktree creation failed",
					hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
				t.Transition(task.EventStageFailed) //nolint:errcheck
			} else {
				dir = wtPath
				b.worktrees[t.ID] = branch
			}
		}

		if t.State == task.StateRunning {
			if err := b.procMgr.Start(ctx, name, nil, dir, cmd, agentArgs...); err != nil {
				logger.ErrorContext(ctx, "stage failed to start", hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
				t.Transition(task.EventStageFailed) //nolint:errcheck
				// Clean up worktree on process start failure to prevent leaks.
				if branch, ok := b.worktrees[t.ID]; ok && b.worktreeMgr != nil {
					if rmErr := b.worktreeMgr.Remove(ctx, branch); rmErr != nil {
						logger.WarnContext(ctx, "worktree cleanup failed",
							hclog.KeyRunID, t.ID, hclog.KeyError, rmErr)
					}
					delete(b.worktrees, t.ID)
				}
			} else {
				logger.InfoContext(ctx, "stage started", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
				b.procs[name] = t.ID
			}
		}

		b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
			RunID:      t.ID,
			TicketID:   t.TicketID,
			State:      t.State,
			Stage:      t.Stage,
			RetryCount: t.RetryCount,
			CreatedAt:  t.CreatedAt,
			UpdatedAt:  time.Now(),
		})
	}

	// Prune any tasks that reached a terminal state during dispatch.
	for id, t := range b.tasks {
		if t.State == task.StateFailed {
			logger.ErrorContext(ctx, "task failed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
			b.failed++
		}
		if t.State == task.StateCompleted || t.State == task.StateFailed {
			b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
				RunID:      t.ID,
				TicketID:   t.TicketID,
				State:      t.State,
				Stage:      t.Stage,
				RetryCount: t.RetryCount,
				CreatedAt:  t.CreatedAt,
				UpdatedAt:  time.Now(),
			})
			delete(b.tasks, id)
			delete(b.stageResultIDs, id)
			delete(b.gateResultIDs, id)
		}
	}
}

// handleProcessExit processes a single exit event from the process manager.
func (b *Broker) handleProcessExit(ctx context.Context, event process.Event) {
	b.mu.Lock()
	defer b.mu.Unlock()

	logger := hclog.FromContext(ctx)

	taskID, ok := b.procs[event.Name]
	if !ok {
		return // orphan process, ignore
	}
	delete(b.procs, event.Name)

	t, ok := b.tasks[taskID]
	if !ok {
		return
	}

	// Gate process exit: task is in StateGated, process is the gate reviewer.
	gateRejected := false
	if t.State == task.StateGated {
		if event.ExitCode == 0 {
			delete(b.gateResultIDs, t.ID)
			t.Transition(task.EventGateApproved) //nolint:errcheck
			logger.InfoContext(ctx, "gate approved",
				hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
		} else {
			maxRetries := 0
			if b.maxRetries != nil {
				maxRetries = b.maxRetries(t.Stage)
			}
			if t.RetryCount < maxRetries {
				// Set ParentMsgID to gate's feedback article so stage reads feedback on retry.
				if resultID, ok := b.gateResultIDs[t.ID]; ok {
					t.ParentMsgID = resultID
				}
				delete(b.gateResultIDs, t.ID)
				t.Transition(task.EventStageRetry) //nolint:errcheck
				logger.InfoContext(ctx, "gate rejected, retrying",
					hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
					"retry_count", t.RetryCount, "max_retries", maxRetries)
			} else {
				delete(b.gateResultIDs, t.ID)
				t.Transition(task.EventGateRejected) //nolint:errcheck
				logger.ErrorContext(ctx, "gate rejected, retries exhausted",
					hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
					hclog.KeyExitCode, event.ExitCode, "retry_count", t.RetryCount)
			}
		}
		// Any gate path that ended in StateFailed should skip routing.
		gateRejected = t.State == task.StateFailed
		// Fall through to dispatch/prune logic below.
		// Store upsert happens at the common path after stage transitions.
	}

	// Transition based on exit code (stage processes only).
	if t.State == task.StateRunning {
		if event.ExitCode == 0 {
			t.Transition(task.EventStageComplete) //nolint:errcheck
			logger.InfoContext(ctx, "stage completed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage, hclog.KeyExitCode, event.ExitCode)
		} else {
			t.Transition(task.EventStageFailed) //nolint:errcheck
			logger.ErrorContext(ctx, "stage failed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage, hclog.KeyExitCode, event.ExitCode)
		}
	}

	b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
		RunID:      t.ID,
		TicketID:   t.TicketID,
		State:      t.State,
		Stage:      t.Stage,
		RetryCount: t.RetryCount,
		CreatedAt:  t.CreatedAt,
		UpdatedAt:  time.Now(),
	})

	// Deterministic routing rules: try before coordinator LLM.
	// Skip routing for gate rejections — a rejected gate means stop, not reroute.
	if t.State == task.StateFailed && !gateRejected && b.evaluator != nil {
		target, reason, matched := b.evaluator.Evaluate(t.Stage, event.ExitCode)
		if matched {
			fromStage := t.Stage // capture before transitions mutate it
			if err := t.Transition(task.EventRouteDecision); err != nil {
				logger.ErrorContext(ctx, "evaluator transition to routing failed",
					hclog.KeyRunID, t.ID, hclog.KeyError, err)
			} else if err := t.Transition(task.EventRouteDecision,
				task.WithTargetStage(target)); err != nil {
				logger.ErrorContext(ctx, "evaluator routing to target failed",
					hclog.KeyRunID, t.ID, hclog.KeyStage, target, hclog.KeyError, err)
				t.Transition(task.EventStageFailed) //nolint:errcheck
			} else {
				logger.InfoContext(ctx, "routing rule matched",
					hclog.KeyRunID, t.ID,
					hclog.KeyTicketID, t.TicketID,
					"from_stage", string(fromStage),
					"to_stage", string(target),
					"reason", reason,
				)
			}

			b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
				RunID:      t.ID,
				TicketID:   t.TicketID,
				State:      t.State,
				Stage:      t.Stage,
				RetryCount: t.RetryCount,
				CreatedAt:  t.CreatedAt,
				UpdatedAt:  time.Now(),
			})
		}
	}

	// Coordinator routing: if a stage failed and a coordinator is configured,
	// transition to StateRouting (prevents pruning) then offload the LLM
	// call to a goroutine so the event loop keeps draining process exits.
	// Skip for gate rejections — gates are terminal decisions.
	if t.State == task.StateFailed && !gateRejected && b.coord != nil {
		if err := t.Transition(task.EventRouteDecision); err != nil {
			logger.ErrorContext(ctx, "transition to routing failed",
				hclog.KeyRunID, t.ID, hclog.KeyError, err)
		} else {
			req := coordinator.RoutingRequest{
				TaskID:      t.ID,
				TicketID:    t.TicketID,
				FailedStage: t.Stage,
				ExitCode:    event.ExitCode,
				Stages:      append([]protocol.Stage(nil), t.Stages...),
				RetryCount:  t.RetryCount,
			}
			savedTaskID := taskID

			b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
				RunID:      t.ID,
				TicketID:   t.TicketID,
				State:      t.State,
				Stage:      t.Stage,
				RetryCount: t.RetryCount,
				CreatedAt:  t.CreatedAt,
				UpdatedAt:  time.Now(),
			})

			go b.routeAsync(ctx, req, savedTaskID)
		}
	}

	// Gate handling: dispatch gate review or auto-approve.
	if t.State == task.StateGated {
		cmd, _ := b.gateCmd(t.Stage, t.ID)
		if cmd == "" {
			// No gate configured — auto-approve.
			t.Transition(task.EventGateApproved) //nolint:errcheck
			logger.InfoContext(ctx, "gate auto-approved",
				hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
		} else {
			b.dispatchGate(ctx, t, cmd, event, logger)
		}

		b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
			RunID:      t.ID,
			TicketID:   t.TicketID,
			State:      t.State,
			Stage:      t.Stage,
			RetryCount: t.RetryCount,
			CreatedAt:  t.CreatedAt,
			UpdatedAt:  time.Now(),
		})
	}

	// If task is now QUEUED at next stage, dispatch it.
	if t.State == task.StateQueued {
		name := processName(t.ID, t.Stage)
		cmd, cmdArgs := b.stageCmd(t.Stage, t.ID)

		if err := t.Transition(task.EventStageStarted); err == nil {
			// For hc-agent stages, post assignment article and pass message-ID as arg.
			// For explicit command stages, pass through configured args unchanged.
			var agentArgs []string
			if cmd == "hc-agent" {
				assignMsgID, assignErr := b.postAssignment(ctx, t)
				if assignErr != nil {
					logger.ErrorContext(ctx, "assignment posting failed",
						hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, assignErr)
					t.Transition(task.EventStageFailed) //nolint:errcheck
				} else if assignMsgID == "" {
					logger.ErrorContext(ctx, "assignment posting returned empty message-id",
						hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)
					t.Transition(task.EventStageFailed) //nolint:errcheck
				} else {
					agentArgs = []string{assignMsgID}
				}
			} else {
				agentArgs = cmdArgs
			}

			// Worktree handling: reuse existing worktree for this task,
			// create one if this stage requires isolation, or inherit CWD.
			dir := ""
			if branch, ok := b.worktrees[t.ID]; ok && b.worktreeMgr != nil {
				// Task already has a worktree — all subsequent stages use it.
				dir = b.worktreeMgr.Path(branch)
			} else if b.worktreeStages[t.Stage] && b.worktreeMgr != nil {
				// First worktree stage — create it.
				branch := fmt.Sprintf("honeycomb/%s", t.ID)
				wtPath, err := b.worktreeMgr.Create(ctx, branch)
				if err != nil {
					logger.ErrorContext(ctx, "worktree creation failed",
						hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
					t.Transition(task.EventStageFailed) //nolint:errcheck
				} else {
					dir = wtPath
					b.worktrees[t.ID] = branch
				}
			}

			if t.State == task.StateRunning {
				if err := b.procMgr.Start(ctx, name, nil, dir, cmd, agentArgs...); err != nil {
					logger.ErrorContext(ctx, "stage failed to start", hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
					t.Transition(task.EventStageFailed) //nolint:errcheck
					// Clean up worktree on process start failure to prevent leaks.
					if branch, ok := b.worktrees[t.ID]; ok && b.worktreeMgr != nil {
						if rmErr := b.worktreeMgr.Remove(ctx, branch); rmErr != nil {
							logger.WarnContext(ctx, "worktree cleanup failed",
								hclog.KeyRunID, t.ID, hclog.KeyError, rmErr)
						}
						delete(b.worktrees, t.ID)
					}
				} else {
					logger.InfoContext(ctx, "stage started", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
					b.procs[name] = t.ID
				}
			}
		}

		b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
			RunID:      t.ID,
			TicketID:   t.TicketID,
			State:      t.State,
			Stage:      t.Stage,
			RetryCount: t.RetryCount,
			CreatedAt:  t.CreatedAt,
			UpdatedAt:  time.Now(),
		})
	}

	// Prune terminal tasks from the active map to prevent unbounded growth.
	// This runs unconditionally so no early-return path can skip cleanup.
	if t.State == task.StateFailed {
		logger.ErrorContext(ctx, "task failed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
		b.failed++
	}
	if t.State == task.StateCompleted {
		logger.InfoContext(ctx, "pipeline completed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID)
	}
	if t.State == task.StateCompleted || t.State == task.StateFailed {
		// Clean up worktree if one was created for this task.
		if branch, ok := b.worktrees[t.ID]; ok && b.worktreeMgr != nil {
			if err := b.worktreeMgr.Remove(ctx, branch); err != nil {
				logger.WarnContext(ctx, "worktree cleanup failed",
					hclog.KeyRunID, t.ID, hclog.KeyError, err)
			}
			delete(b.worktrees, t.ID)
		}
		b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
			RunID:      t.ID,
			TicketID:   t.TicketID,
			State:      t.State,
			Stage:      t.Stage,
			RetryCount: t.RetryCount,
			CreatedAt:  t.CreatedAt,
			UpdatedAt:  time.Now(),
		})
		delete(b.tasks, taskID)
		delete(b.stageResultIDs, taskID)
		delete(b.gateResultIDs, taskID)
	}
}

// routeAsync calls the coordinator outside the broker lock, then applies
// the result under lock. Signals submitCh so the event loop dispatches
// the re-queued task or prunes a failed one.
func (b *Broker) routeAsync(ctx context.Context, req coordinator.RoutingRequest, taskID string) {
	logger := hclog.FromContext(ctx)

	decision, routeErr := b.coord.Route(ctx, req)

	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.tasks[taskID]
	if !ok {
		return // task was removed (e.g., context cancelled)
	}
	if t.State != task.StateRouting {
		logger.WarnContext(ctx, "coordinator decision dropped: task no longer routing",
			hclog.KeyRunID, taskID, hclog.KeyState, string(t.State))
		return
	}

	if routeErr != nil {
		logger.WarnContext(ctx, "coordinator routing failed",
			hclog.KeyRunID, t.ID,
			hclog.KeyTicketID, t.TicketID,
			hclog.KeyError, routeErr,
		)
		t.Transition(task.EventStageFailed) //nolint:errcheck
	} else if err := t.Transition(task.EventRouteDecision,
		task.WithTargetStage(decision.TargetStage)); err != nil {
		logger.ErrorContext(ctx, "routing to target stage failed",
			hclog.KeyRunID, t.ID, hclog.KeyStage, decision.TargetStage, hclog.KeyError, err)
		t.Transition(task.EventStageFailed) //nolint:errcheck
	} else {
		logger.InfoContext(ctx, "coordinator routed task",
			hclog.KeyRunID, t.ID,
			hclog.KeyTicketID, t.TicketID,
			"from_stage", string(req.FailedStage),
			hclog.KeyStage, string(decision.TargetStage),
			"reasoning", decision.Reasoning,
		)
	}

	b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
		RunID:      t.ID,
		TicketID:   t.TicketID,
		State:      t.State,
		Stage:      t.Stage,
		RetryCount: t.RetryCount,
		CreatedAt:  t.CreatedAt,
		UpdatedAt:  time.Now(),
	})

	// Signal the event loop to dispatch the re-queued task or prune failed.
	select {
	case b.submitCh <- struct{}{}:
	default:
	}
}
