package pipeline

import (
	"fmt"
	"testing"

	"github.com/theappiary/honeycomb/internal/protocol"
)

func TestFinished(t *testing.T) {
	tests := []struct {
		name   string
		stages []StageState
		want   bool
	}{
		{
			name:   "all pending",
			stages: []StageState{StatePending, StatePending},
			want:   false,
		},
		{
			name:   "one running",
			stages: []StageState{StateCompleted, StateRunning, StatePending},
			want:   false,
		},
		{
			name:   "one gated",
			stages: []StageState{StateCompleted, StateGated},
			want:   false,
		},
		{
			name:   "all completed",
			stages: []StageState{StateCompleted, StateCompleted},
			want:   true,
		},
		{
			name:   "one failed",
			stages: []StageState{StateCompleted, StateFailed},
			want:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := Model{
				stages: make([]StageInfo, len(tt.stages)),
			}
			for i, state := range tt.stages {
				m.stages[i] = StageInfo{
					Name:  protocol.Stage(fmt.Sprintf("stage-%d", i)),
					State: state,
				}
			}
			if got := m.Finished(); got != tt.want {
				t.Errorf("Model.Finished() = %v, want %v", got, tt.want)
			}
		})
	}
}
