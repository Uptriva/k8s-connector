package pipeline

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/uptriva/k8s-connector/internal/model"
)

type fakeOutput struct {
	mu      sync.Mutex
	batches [][]model.Item
	fail    int
}

func (f *fakeOutput) Name() string { return "fake" }

func (f *fakeOutput) SendBatch(ctx context.Context, items []model.Item) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail > 0 {
		f.fail--
		return errors.New("injected failure")
	}
	cp := make([]model.Item, len(items))
	copy(cp, items)
	f.batches = append(f.batches, cp)
	return nil
}

func (f *fakeOutput) batchCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.batches)
}

func (f *fakeOutput) itemCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, b := range f.batches {
		n += len(b)
	}
	return n
}

func TestBatchingBySize(t *testing.T) {
	out := &fakeOutput{}
	p := New(3, time.Hour, out)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)
	for i := 0; i < 3; i++ {
		p.In() <- model.Event{}
	}
	deadline := time.Now().Add(2 * time.Second)
	for out.batchCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if out.batchCount() != 1 {
		t.Fatalf("batches = %d, want 1 after reaching size", out.batchCount())
	}
	if out.itemCount() != 3 {
		t.Errorf("items = %d, want 3", out.itemCount())
	}
}

func TestFlushOnShutdown(t *testing.T) {
	out := &fakeOutput{}
	p := New(100, time.Hour, out)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(done)
	}()
	p.In() <- model.Event{}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pipeline did not stop after cancel")
	}
	if out.itemCount() != 1 {
		t.Errorf("items after shutdown flush = %d, want 1", out.itemCount())
	}
}

func TestRetryThenSucceed(t *testing.T) {
	out := &fakeOutput{fail: 2}
	p := New(1, time.Hour, out)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)
	p.In() <- model.Event{}
	deadline := time.Now().Add(10 * time.Second)
	for out.batchCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if out.itemCount() != 1 {
		t.Errorf("items after retries = %d, want 1 (retry must eventually deliver)", out.itemCount())
	}
}
