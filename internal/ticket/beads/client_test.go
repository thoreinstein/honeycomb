package beads

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/theappiary/honeycomb/internal/broker"
)

func TestClient_Fetch(t *testing.T) {
	tests := []struct {
		name     string
		ticketID string
		runner   CommandRunner
		want     broker.TicketContent
		wantErr  bool
	}{
		{
			name:     "success",
			ticketID: "123",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return []byte(`[{"id":"123","title":"Test Ticket","description":"Test Description","acceptance_criteria":"Test AC"}]`), nil
			},
			want: broker.TicketContent{
				ID:                 "123",
				Title:              "Test Ticket",
				Description:        "Test Description",
				AcceptanceCriteria: "Test AC",
			},
			wantErr: false,
		},
		{
			name:     "not found",
			ticketID: "456",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return []byte(`[]`), nil
			},
			want:    broker.TicketContent{},
			wantErr: true,
		},
		{
			name:     "cli error",
			ticketID: "789",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return nil, fmt.Errorf("cli failed")
			},
			want:    broker.TicketContent{},
			wantErr: true,
		},
		{
			name:     "invalid json",
			ticketID: "000",
			runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return []byte(`{invalid}`), nil
			},
			want:    broker.TicketContent{},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewClient(tt.runner)
			got, err := c.Fetch(context.Background(), tt.ticketID)
			if (err != nil) != tt.wantErr {
				t.Errorf("Client.Fetch() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Client.Fetch() = %v, want %v", got, tt.want)
			}
		})
	}
}
