package task

import (
	"errors"
	"sync"
)

type Manager struct {
	mu        sync.RWMutex
	tasks     map[int]Task
	nextID    int
	processor Processor
	queue     chan int
	workers   sync.WaitGroup
	started   bool
	stopped   bool
}

func NewManager(p Processor) *Manager {
	return &Manager{
		tasks:     make(map[int]Task),
		nextID:    1,
		processor: p,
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
	return nil
}

// SubmitTask returns immediately; a worker processes the task later.
func (m *Manager) SubmitTask(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.started || m.stopped {
		return errors.New("worker pool is not running")
	}
	t, ok := m.tasks[id]
	if !ok {
		return errors.New("task not found")
	}
	if err := t.UpdateStatus(StatusQueued); err != nil {
		return err
	}

	select {
	case m.queue <- id:
		m.tasks[id] = t
		return nil
	default:
		return errors.New("task queue is full")
	}
}

func (m *Manager) worker() {
	defer m.workers.Done()
	for id := range m.queue {
		_, _ = m.process(id, StatusQueued)
	}
}

// Stop rejects new submissions, drains the queue, and waits for all workers.
// It is safe to call more than once.
func (m *Manager) Stop() {
	m.mu.Lock()
	if !m.stopped {
		m.stopped = true
		if m.started {
			close(m.queue)
		}
	}
	m.mu.Unlock()
	m.workers.Wait()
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
	result, err := m.processor.Process(t.Input)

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
