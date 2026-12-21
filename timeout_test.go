package gogravity

import (
	"testing"
	"time"
)

func TestNewTimeout(t *testing.T) {
	tests := []struct {
		name   string
		config time.Duration
		want   time.Duration
	}{
		{"default", 0, 30 * time.Second},
		{"custom", 5 * time.Second, 5 * time.Second},
		{"disabled", -1, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g, ok := New(Config{Timeout: tt.config}).(*gravity)
			if !ok {
				t.Fatal("unexpected type")
			}
			if g.client.Timeout != tt.want {
				t.Errorf("got %v, want %v", g.client.Timeout, tt.want)
			}
		})
	}
}
