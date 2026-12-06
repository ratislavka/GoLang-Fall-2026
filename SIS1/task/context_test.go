package task

import (
	"context"
	"errors"
	"testing"
	"time"
)

type waitingProcessor struct{ started chan struct{} }

func (p waitingProcessor) Process(input string) (Result, error) {
	return p.ProcessContext(context.Background(), input)
}

func (p waitingProcessor) ProcessContext(ctx context.Context, input string) (Result, error) {
	close(p.started)
	<-ctx.Done()
	return Result{}, ctx.Err()
}

func TestProcessingTimeout(t *testing.T) {
	p := waitingProcessor{make(chan struct{})}
	m := NewManager(p)
	m.processingTimeout = 30 * time.Millisecond
	if err := m.Start(2, 1); err != nil {
		t.Fatal(err)
	}
	defer m.Stop()
	created, err := m.CreateAndSubmit(context.Background(), "valid input")
	if err != nil {
		t.Fatal(err)
	}
	m.Stop()
	got, err := m.GetTask(created.ID)
	if err != nil || got.Status != StatusFailed || got.Error != context.DeadlineExceeded.Error() || got.Result != (Result{}) {
		t.Fatalf("expected timed out task, got %+v, %v", got, err)
	}
}

func TestShutdownTimeoutCancelsProcessing(t *testing.T) {
	p := waitingProcessor{make(chan struct{})}
	m := NewManager(p)
	if err := m.Start(2, 1); err != nil {
		t.Fatal(err)
	}
	defer m.Stop()
	created, err := m.CreateAndSubmit(context.Background(), "valid input")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := m.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown timeout, got %v", err)
	}
	m.Stop()
	got, err := m.GetTask(created.ID)
	if err != nil || got.Status != StatusFailed || got.Error != context.Canceled.Error() {
		t.Fatalf("expected canceled task, got %+v, %v", got, err)
	}
	if _, err := m.CreateAndSubmit(context.Background(), "new"); !errors.Is(err, ErrPoolStopped) {
		t.Fatalf("expected shutdown rejection, got %v", err)
	}
}

func TestTextProcessorCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := (TextProcessor{}).ProcessContext(ctx, "Hello Go world")
	if !errors.Is(err, context.Canceled) || got != (Result{}) {
		t.Fatalf("expected cancellation, got %+v, %v", got, err)
	}
}
