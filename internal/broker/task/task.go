package task

import (
	"fmt"
	"time"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// Task tracks a pipeline run through its lifecycle states.
type Task struct {
	ID            string
	TicketID      string
	State         State
	Stage         protocol.Stage
	Stages        []protocol.Stage
	Successors    map[protocol.Stage]protocol.Stage // on_success DAG edges
	RetryCount    int
	ParentMsgID   string
	FeedbackMsgID string // review/gate feedback article (backward routing only)
	TicketBody    string // formatted ticket content, set before dispatch
	History       []Transition
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// NewTask creates a task in QUEUED state at the first stage.
// entry is the starting stage. stages is the full set of valid stages
// (for hasStage validation). successors maps each stage to its on_success
// target — if a stage has no entry in the map, it is terminal.
// Panics if stages is empty.
func NewTask(id, ticketID string, entry protocol.Stage, stages []protocol.Stage, successors map[protocol.Stage]protocol.Stage) *Task {
	if len(stages) == 0 {
		panic("task: stages cannot be empty")
	}
	found := false
	for _, s := range stages {
		if s == entry {
			found = true
			break
		}
	}
	if !found {
		panic(fmt.Sprintf("task: entry stage %q not in stages", entry))
	}
	stagesCopy := append([]protocol.Stage(nil), stages...)
	var succs map[protocol.Stage]protocol.Stage
	if successors != nil {
		succs = make(map[protocol.Stage]protocol.Stage, len(successors))
		for k, v := range successors {
			succs[k] = v
		}
	}
	now := time.Now()
	return &Task{
		ID:         id,
		TicketID:   ticketID,
		State:      StateQueued,
		Stage:      entry,
		Stages:     stagesCopy,
		Successors: succs,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
}

type transitionContext struct {
	targetStage protocol.Stage
	hasTarget   bool
}

// TransitionOption configures a transition.
type TransitionOption func(*transitionContext)

// WithTargetStage sets the stage to route to (used with EventRouteDecision
// from StateRouting).
func WithTargetStage(stage protocol.Stage) TransitionOption {
	return func(tc *transitionContext) {
		tc.targetStage = stage
		tc.hasTarget = true
	}
}

// Transition applies an event to the task's current state.
// Returns an error if the transition is invalid.
func (t *Task) Transition(event Event, opts ...TransitionOption) error {
	tc := &transitionContext{}
	for _, o := range opts {
		o(tc)
	}

	key := transitionKey{From: t.State, Event: event}
	next, ok := transitions[key]
	if !ok {
		return fmt.Errorf("invalid transition: %s + %s", t.State, event)
	}

	// Special case: gate_approved on final stage -> COMPLETED
	if event == EventGateApproved && t.isFinalStage() {
		next = StateCompleted
	}

	// Validate preconditions before mutating state.
	if t.State == StateRouting && next == StateQueued && tc.hasTarget {
		if !t.hasStage(tc.targetStage) {
			return fmt.Errorf("invalid target stage %q: not in pipeline %v", tc.targetStage, t.Stages)
		}
	}

	now := time.Now()
	t.History = append(t.History, Transition{
		From:      t.State,
		To:        next,
		Event:     event,
		Stage:     t.Stage,
		Timestamp: now,
	})

	// Side effects
	switch {
	case event == EventGateApproved && next == StateQueued:
		t.advanceStage()
	case t.State == StateRouting && next == StateQueued:
		t.RetryCount++
		if tc.hasTarget {
			t.Stage = tc.targetStage
		}
	case event == EventStageRetry && next == StateQueued:
		// Retry in place — same stage, increment count.
		t.RetryCount++
	}

	t.State = next
	t.UpdatedAt = now
	return nil
}

// isFinalStage returns true if the current stage has no on_success successor.
// Falls back to slice-based check when no Successors map is set (backward compat).
func (t *Task) isFinalStage() bool {
	if t.Successors != nil {
		_, hasNext := t.Successors[t.Stage]
		return !hasNext
	}
	return t.Stage == t.Stages[len(t.Stages)-1]
}

// hasStage returns true if stage is in the task's pipeline.
func (t *Task) hasStage(stage protocol.Stage) bool {
	for _, s := range t.Stages {
		if s == stage {
			return true
		}
	}
	return false
}

// advanceStage moves to the on_success successor of the current stage.
// Falls back to slice-based advancement when no Successors map is set.
func (t *Task) advanceStage() {
	if t.Successors != nil {
		if next, ok := t.Successors[t.Stage]; ok {
			t.Stage = next
			return
		}
		return // terminal stage, no successor
	}
	// Fallback: linear slice advancement.
	for i, s := range t.Stages {
		if s == t.Stage && i+1 < len(t.Stages) {
			t.Stage = t.Stages[i+1]
			return
		}
	}
}
