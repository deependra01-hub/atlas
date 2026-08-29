package messaging

import (
	"context"
	"sync"
)

type MemoryPublisher struct {
	mu     sync.Mutex
	events map[string][][]byte
}

func NewMemoryPublisher() *MemoryPublisher {
	return &MemoryPublisher{events: make(map[string][][]byte)}
}

func (m *MemoryPublisher) Publish(_ context.Context, subject string, payload []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	copied := append([]byte(nil), payload...)
	m.events[subject] = append(m.events[subject], copied)
	return nil
}

func (m *MemoryPublisher) Messages(subject string) [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, 0, len(m.events[subject]))
	for _, payload := range m.events[subject] {
		out = append(out, append([]byte(nil), payload...))
	}
	return out
}

