package task

import (
	"fmt"
	"time"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// Task tracks a pipeline run through its lifecycle states.
type Task struct {
	ID         string
	TicketID   string
	State      State
	Stage      protocol.Stage
	Stages     []protocol.Stage
	RetryCount int
	History    []Transition
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// NewTask creates a task in QUEUED state at the first stage.
// Panics if stages is empty — a pipeline must have at least one stage.
func NewTask(id, ticketID string, stages []protocol.Stage) *Task {
	if len(stages) == 0 {
		panic("task: stages cannot be empty")
	}
	stagesCopy := append([]protocol.Stage(nil), stages...)
	now := time.Now()
	return &Task{
		ID:        id,
		TicketID:  ticketID,
		State:     StateQueued,
		Stage:     stagesCopy[0],
		Stages:    stagesCopy,
		CreatedAt: now,
		UpdatedAt: now,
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
		if tc.hasTarget {
			t.Stage = tc.targetStage
		}
		t.RetryCount++
	case event == EventStageRetry && next == StateQueued:
		// Retry in place — same stage, increment count.
		t.RetryCount++
	}

	t.State = next
	t.UpdatedAt = now
	return nil
}

// isFinalStage returns true if the task is at the last stage in its pipeline.
func (t *Task) isFinalStage() bool {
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

// advanceStage moves to the next stage in the pipeline.
func (t *Task) advanceStage() {
	for i, s := range t.Stages {
		if s == t.Stage && i+1 < len(t.Stages) {
			t.Stage = t.Stages[i+1]
			return
		}
	}
}
