package task

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestStartAndStop(t *testing.T) {
	m := NewManager(TextProcessor{})
	if err := m.Start(1, 3); err == nil {
		t.Fatal("expected error for fewer than 2 workers")
	}
	if err := m.Start(2, 0); err == nil {
		t.Fatal("expected error for zero queue capacity")
	}
	if err := m.SubmitTask(1); err == nil {
		t.Fatal("expected error before starting workers")
	}
	if err := m.Start(2, 3); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(2, 3); err == nil {
		t.Fatal("expected error when starting twice")
	}

	m.Stop()
	m.Stop() // Repeated shutdown must be safe.
	if err := m.Start(2, 3); err == nil {
		t.Fatal("expected error when starting after shutdown")
	}
	if _, err := m.CreateTask("new task"); err == nil {
		t.Fatal("expected task creation to fail after shutdown")
	}
	if err := m.SubmitTask(1); err == nil {
		t.Fatal("expected submission to fail after shutdown")
	}
}

func TestAsyncProcessingAndResults(t *testing.T) {
	m := NewManager(TextProcessor{})
	if err := m.Start(3, 12); err != nil {
		t.Fatal(err)
	}
	defer m.Stop()

	inputs := []string{"One", "Two words", "Three short words", "Hello Go world", "Another example here"}
	ids := make([]int, len(inputs))
	for i, input := range inputs {
		created, err := m.CreateTask(input)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = created.ID
		if err := m.SubmitTask(created.ID); err != nil {
			t.Fatal(err)
		}
	}

	m.Stop() // All accepted tasks must finish, including any still queued.
	for i, id := range ids {
		got, err := m.GetTask(id)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := (TextProcessor{}).Process(inputs[i])
		if got.Status != StatusCompleted || got.Result != want {
			t.Errorf("task %d: got (%s, %+v), want (Completed, %+v)", id, got.Status, got.Result, want)
		}
		if err := m.SubmitTask(id); err == nil {
			t.Errorf("accepted task %d after shutdown", id)
		}
	}
}

func TestInvalidSubmissions(t *testing.T) {
	m := NewManager(TextProcessor{})
	if err := m.Start(2, 2); err != nil {
		t.Fatal(err)
	}
	defer m.Stop()

	if err := m.SubmitTask(999); err == nil {
		t.Fatal("expected error for missing task")
	}
	created, _ := m.CreateTask("Hello")
	if err := m.SubmitTask(created.ID); err != nil {
		t.Fatal(err)
	}
	if err := m.SubmitTask(created.ID); err == nil {
		t.Fatal("duplicate submission was accepted")
	}
	if _, err := m.ProcessTask(created.ID); err == nil {
		t.Fatal("synchronous processing should reject a submitted task")
	}
	m.Stop()
	if err := m.SubmitTask(created.ID); err == nil {
		t.Fatal("completed task was accepted again")
	}
}

type gatedProcessor struct {
	started chan struct{}
	release <-chan struct{}
}

func (p gatedProcessor) Process(input string) (Result, error) {
	p.started <- struct{}{}
	<-p.release
	return (TextProcessor{}).Process(input)
}

func TestConcurrentWorkersAndFullQueue(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 2)
	m := NewManager(gatedProcessor{started: started, release: release})
	if err := m.Start(2, 1); err != nil {
		t.Fatal(err)
	}

	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); m.Stop() })

	ids := make([]int, 4)
	for i := range ids {
		created, err := m.CreateTask(fmt.Sprintf("Task number %d", i))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = created.ID
	}

	// Make sure each worker has picked up its task before submitting the next.
	// Both must start while the first is still blocked, proving real overlap.
	for _, id := range ids[:2] {
		if err := m.SubmitTask(id); err != nil {
			t.Fatal(err)
		}
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("two workers did not process tasks concurrently")
		}
	}
	for _, id := range ids[:2] {
		got, err := m.GetTask(id)
		if err != nil || got.Status != StatusProcessing {
			t.Fatalf("task %d should be processing, got %+v, %v", id, got, err)
		}
	}

	// The two workers are occupied, leaving exactly one queue slot.
	if err := m.SubmitTask(ids[2]); err != nil {
		t.Fatal(err)
	}
	if err := m.SubmitTask(ids[3]); err == nil {
		t.Fatal("expected full queue to reject fourth task")
	}
	pending, _ := m.GetTask(ids[3])
	if pending.Status != StatusPending {
		t.Fatalf("rejected task status = %s, want Pending", pending.Status)
	}
	queued, _ := m.GetTask(ids[2])
	if queued.Status != StatusQueued {
		t.Fatalf("queued task status = %s, want Queued", queued.Status)
	}

	unblock()
	m.Stop()
	for _, id := range ids[:3] {
		got, err := m.GetTask(id)
		if err != nil || got.Status != StatusCompleted || got.Result.WordCount != 3 {
			t.Errorf("accepted task %d not completed correctly: %+v, %v", id, got, err)
		}
	}
	pending, _ = m.GetTask(ids[3])
	if pending.Status != StatusPending {
		t.Errorf("rejected task became %s, want Pending", pending.Status)
	}
}

func TestConcurrentCreationRetrievalAndSubmission(t *testing.T) {
	m := NewManager(TextProcessor{})
	if err := m.Start(4, 50); err != nil {
		t.Fatal(err)
	}
	defer m.Stop()

	var wg sync.WaitGroup
	ids := make([]int, 40)
	errs := make(chan error, len(ids))
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			created, err := m.CreateTask(fmt.Sprintf("Text number %d", i))
			if err != nil {
				errs <- err
				return
			}
			ids[i] = created.ID
			if err := m.SubmitTask(created.ID); err != nil {
				errs <- err
				return
			}
			if _, err := m.GetTask(created.ID); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	m.Stop()

	seen := make(map[int]bool)
	for _, id := range ids {
		if id == 0 || seen[id] {
			t.Fatalf("missing or duplicate task ID: %d", id)
		}
		seen[id] = true
		got, err := m.GetTask(id)
		if err != nil || got.Status != StatusCompleted || got.Result.WordCount != 3 {
			t.Errorf("task %d: got %+v, error %v", id, got, err)
		}
	}
}

func TestConcurrentSubmissionAndShutdown(t *testing.T) {
	m := NewManager(TextProcessor{})
	if err := m.Start(3, 100); err != nil {
		t.Fatal(err)
	}
	ids := make([]int, 60)
	for i := range ids {
		created, err := m.CreateTask("One two three")
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = created.ID
	}
	if err := m.SubmitTask(ids[0]); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	accepted := make([]bool, len(ids))
	accepted[0] = true
	start := make(chan struct{})
	for i := 1; i < len(ids); i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if m.SubmitTask(ids[i]) == nil {
				accepted[i] = true
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		m.Stop()
	}()
	close(start)
	wg.Wait()
	m.Stop()

	for i, id := range ids {
		got, err := m.GetTask(id)
		if err != nil {
			t.Fatal(err)
		}
		if accepted[i] && (got.Status != StatusCompleted || got.Result.WordCount != 3) {
			t.Errorf("accepted task %d was lost: %+v", id, got)
		}
		if !accepted[i] && got.Status != StatusPending {
			t.Errorf("rejected task %d unexpectedly became %s", id, got.Status)
		}
	}
}

type failingProcessor struct{}

func (failingProcessor) Process(string) (Result, error) {
	return Result{}, errors.New("example processor error")
}

func TestProcessorFailure(t *testing.T) {
	m := NewManager(failingProcessor{})
	if err := m.Start(2, 2); err != nil {
		t.Fatal(err)
	}
	created, _ := m.CreateTask("valid input")
	if err := m.SubmitTask(created.ID); err != nil {
		t.Fatal(err)
	}
	m.Stop()
	got, _ := m.GetTask(created.ID)
	if got.Status != StatusFailed || got.Error != "example processor error" {
		t.Fatalf("expected Failed status and error, got %+v", got)
	}
}
