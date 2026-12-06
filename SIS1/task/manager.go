package task

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrQueueFull   = errors.New("task queue is full")
	ErrPoolStopped = errors.New("worker pool is not running")
)

type Manager struct {
	mu                sync.RWMutex
	tasks             map[int]Task
	nextID            int
	processor         Processor
	queue             chan int
	workers           sync.WaitGroup
	started           bool
	stopped           bool
	done              chan struct{}
	ctx               context.Context
	cancel            context.CancelFunc
	processingTimeout time.Duration
}

func NewManager(p Processor) *Manager {
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		tasks:             make(map[int]Task),
		nextID:            1,
		processor:         p,
		done:              make(chan struct{}),
		ctx:               ctx,
		cancel:            cancel,
		processingTimeout: 5 * time.Second,
	}
}

func (m *Manager) CreateTask(input string) (Task, error) {
	t := Task{Input: input, Status: StatusPending}
	if err := t.Validate(); err != nil {
		return Task{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return Task{}, errors.New("manager is stopped")
	}
	t.ID = m.nextID
	m.nextID++
	m.tasks[t.ID] = t
	return t, nil
}

func (m *Manager) GetTask(id int) (Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, errors.New("task not found")
	}
	return t, nil
}

// ProcessTask keeps the synchronous behavior used in Checkpoint 1.
func (m *Manager) ProcessTask(id int) (Task, error) {
	return m.process(id, StatusPending)
}

// Start launches a fixed number of workers with a bounded queue.
func (m *Manager) Start(workerCount, queueCapacity int) error {
	if workerCount < 2 || queueCapacity < 1 {
		return errors.New("need at least 2 workers and a positive queue capacity")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started || m.stopped {
		return errors.New("worker pool already started or stopped")
	}
	m.queue = make(chan int, queueCapacity)
	m.started = true
	m.workers.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go m.worker()
	}
	go func() {
		m.workers.Wait()
		m.cancel()
		close(m.done)
	}()
	return nil
}

// SubmitTask returns immediately; a worker processes the task later.
func (m *Manager) SubmitTask(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.started || m.stopped {
		return ErrPoolStopped
	}
	t, ok := m.tasks[id]
	if !ok {
		return errors.New("task not found")
	}
	return m.enqueue(&t)
}

// enqueue is shared by both submission methods. The caller holds m.mu.
func (m *Manager) enqueue(t *Task) error {
	if err := t.UpdateStatus(StatusQueued); err != nil {
		return err
	}
	select {
	case m.queue <- t.ID:
		m.tasks[t.ID] = *t
		return nil
	default:
		return ErrQueueFull
	}
}

// CreateAndSubmit atomically accepts a new task or stores nothing on failure.
func (m *Manager) CreateAndSubmit(ctx context.Context, input string) (Task, error) {
	t := Task{Input: input, Status: StatusPending}
	if err := t.Validate(); err != nil {
		return Task{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	if !m.started || m.stopped {
		return Task{}, ErrPoolStopped
	}
	t.ID = m.nextID
	if err := m.enqueue(&t); err != nil {
		return Task{}, err
	}
	m.nextID++
	return t, nil
}

func (m *Manager) worker() {
	defer m.workers.Done()
	for id := range m.queue {
		_, _ = m.process(id, StatusQueued)
	}
}

// BeginShutdown rejects submissions and lets workers drain the closed queue.
func (m *Manager) BeginShutdown() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.stopped {
		m.stopped = true
		if m.started {
			close(m.queue)
		} else {
			m.cancel()
			close(m.done)
		}
	}
}

// Shutdown waits for workers, or cancels processing if the deadline expires.
func (m *Manager) Shutdown(ctx context.Context) error {
	m.BeginShutdown()
	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		m.cancel()
		return ctx.Err()
	}
}

// Stop preserves the blocking shutdown from Checkpoint 2.
func (m *Manager) Stop() {
	_ = m.Shutdown(context.Background())
}

func (m *Manager) process(id int, requiredStatus string) (Task, error) {
	m.mu.Lock()
	if requiredStatus == StatusPending && (m.started || m.stopped) {
		m.mu.Unlock()
		return Task{}, errors.New("use SubmitTask after starting the worker pool")
	}
	t, ok := m.tasks[id]
	if !ok {
		m.mu.Unlock()
		return Task{}, errors.New("task not found")
	}
	if t.Status != requiredStatus {
		m.mu.Unlock()
		return Task{}, errors.New("task is not in the required state")
	}
	if err := t.UpdateStatus(StatusProcessing); err != nil {
		m.mu.Unlock()
		return Task{}, err
	}
	m.tasks[id] = t
	m.mu.Unlock()

	// Do the actual work without holding the map lock.
	ctx, cancel := context.WithTimeout(m.ctx, m.processingTimeout)
	defer cancel()
	var result Result
	var err error
	if err = ctx.Err(); err == nil {
		if p, ok := m.processor.(ContextProcessor); ok {
			result, err = p.ProcessContext(ctx, t.Input)
		} else {
			result, err = m.processor.Process(t.Input)
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		t.Error = err.Error()
		_ = t.UpdateStatus(StatusFailed)
	} else {
		t.Result = result
		_ = t.UpdateStatus(StatusCompleted)
	}
	m.tasks[id] = t
	return t, err
}
