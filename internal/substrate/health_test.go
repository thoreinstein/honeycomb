package substrate

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSanitize(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"clean string", "hello", "hello"},
		{"strips CR", "hel\rlo", "hello"},
		{"strips LF", "hel\nlo", "hello"},
		{"strips CRLF", "hel\r\nlo", "hello"},
		{"strips multiple", "\r\nhello\r\nworld\r\n", "helloworld"},
		{"empty string", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, sanitize(tt.input))
		})
	}
}

func TestWaitForHealthy_ImmediateSuccess(t *testing.T) {
	ctx := context.Background()
	calls := 0
	check := func(context.Context) error {
		calls++
		return nil
	}
	err := waitForHealthy(ctx, "test", check, 5*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, 1, calls)
}

func TestWaitForHealthy_EventualSuccess(t *testing.T) {
	ctx := context.Background()
	calls := 0
	check := func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("not ready")
		}
		return nil
	}
	err := waitForHealthy(ctx, "test", check, 5*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, 3, calls)
}

func TestWaitForHealthy_Timeout(t *testing.T) {
	ctx := context.Background()
	check := func(context.Context) error {
		return errors.New("never ready")
	}
	err := waitForHealthy(ctx, "test", check, 200*time.Millisecond)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "test")
	assert.Contains(t, err.Error(), "never ready")
}

func TestWaitForHealthy_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	check := func(context.Context) error {
		return errors.New("not ready")
	}
	err := waitForHealthy(ctx, "test", check, 5*time.Second)
	assert.Error(t, err)
}
