package pipeline

import (
	"fmt"
	"testing"

	"github.com/theappiary/honeycomb/internal/protocol"
)

func TestFinished(t *testing.T) {
	// Each stage case carries both the overall StageState and the per-stage
	// GateState so we can distinguish a gated-waiting stage (still active,
	// pipeline not finished) from a gated-rejected stage (historical row
	// preserved in StateGated but terminal for the iteration — pipeline
	// can still be considered finished if nothing else is active).
	type stageCase struct {
		state StageState
		gate  GateState
	}
	tests := []struct {
		name   string
		stages []stageCase
		want   bool
	}{
		{
			name:   "all pending",
			stages: []stageCase{{StatePending, GateWaiting}, {StatePending, GateWaiting}},
			want:   false,
		},
		{
			name:   "one running",
			stages: []stageCase{{StateCompleted, GateApproved}, {StateRunning, GateWaiting}, {StatePending, GateWaiting}},
			want:   false,
		},
		{
			name:   "gated waiting blocks finish",
			stages: []stageCase{{StateCompleted, GateApproved}, {StateGated, GateWaiting}},
			want:   false,
		},
		{
			// A rejected-gate iteration is preserved in StateGated so the
			// overview can show the historical row, but it must not block
			// Finished() — otherwise a rejected → retry → retry-completes
			// flow never terminates. This is the regression guarded by the
			// Review stage's failure report.
			name:   "gated rejected is terminal for that iteration",
			stages: []stageCase{{StateGated, GateRejected}, {StateCompleted, GateApproved}},
			want:   true,
		},
		{
			name:   "gated approved is terminal (already StateCompleted)",
			stages: []stageCase{{StateCompleted, GateApproved}, {StateCompleted, GateApproved}},
			want:   true,
		},
		{
			name:   "all completed",
			stages: []stageCase{{StateCompleted, GateWaiting}, {StateCompleted, GateWaiting}},
			want:   true,
		},
		{
			name:   "one failed",
			stages: []stageCase{{StateCompleted, GateWaiting}, {StateFailed, GateWaiting}},
			want:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := Model{
				stages: make([]StageInfo, len(tt.stages)),
			}
			for i, sc := range tt.stages {
				m.stages[i] = StageInfo{
					Name:      protocol.Stage(fmt.Sprintf("stage-%d", i)),
					State:     sc.state,
					GateState: sc.gate,
				}
			}
			if got := m.Finished(); got != tt.want {
				t.Errorf("Model.Finished() = %v, want %v", got, tt.want)
			}
		})
	}
}
