# SIS Project - Checkpoint 2

## Overview

This is the same in-memory text analyzer from Checkpoint 1. Each task counts the words, characters (excluding spaces, tabs, and newlines), and vowels in its input text.

Checkpoint 2 adds concurrent processing with a worker pool. All tasks and results remain in memory; no database or HTTP server is used.

## Files

- `main.go`: demonstrates concurrent processing.
- `task/task.go`: task data, input validation, and status transitions.
- `task/processor.go`: unchanged text analyzer and `Processor` interface.
- `task/manager.go`: in-memory storage, task submission, worker pool, and shutdown.
- `task/task_test.go`: original Checkpoint 1 tests.
- `task/concurrency_test.go`: Checkpoint 2 concurrency tests.

## How It Works

1. Call `NewManager(TextProcessor{})`.
2. Call `Start(2, 3)` to start **2 workers** and a buffered channel queue with capacity **3**.
3. `CreateTask(input)` validates input, assigns a unique ID, and saves a `Pending` task.
4. `SubmitTask(id)` places the task ID into the queue and returns without waiting for processing.
5. A worker takes the ID from the queue, runs the text analyzer, and saves the result.
6. `GetTask(id)` retrieves a copy of the task, even while workers are running.
7. `Stop()` stops accepting tasks, closes the queue, finishes all accepted tasks, and waits for the workers to exit. Calling `Stop()` again is safe.

The number of workers and queue capacity are configurable using `Start(workerCount, queueCapacity)`. There must be at least 2 workers and a positive capacity. Workers are reused for multiple tasks; the system does **not** start a new goroutine for each task.

**Full queue:** `SubmitTask` returns `task queue is full` immediately. The rejected task remains `Pending` and can be submitted again later if the pool is still running.

**Invalid submissions:** Missing tasks, duplicate submissions, submissions before starting, and submissions after stopping return errors. Creation also stops after `Stop()`.

## Task Lifecycle

`Pending -> Queued -> Processing -> Completed`

- `Pending`: created, not yet accepted by the queue.
- `Queued`: accepted, waiting for a worker.
- `Processing`: a worker is analyzing the input.
- `Completed`: the result is stored.
- `Failed`: the processor returned an error; the error message is stored in `Task.Error`.

An unsuccessful queue submission leaves the task `Pending`. A task that is `Queued`, `Processing`, `Completed`, or `Failed` cannot be submitted again. For compatibility with Checkpoint 1, `ProcessTask(id)` still allows direct synchronous processing from `Pending` to `Processing` to `Completed` (or `Failed`) **before the worker pool is started**. Once workers are started, tasks must use `SubmitTask`.

## Concurrency Safety

- A `sync.RWMutex` protects the task map, task fields, unique IDs, and worker pool state.
- Submission checks and queue sends use one lock so duplicate submissions are prevented and shutdown cannot close the channel while a task is being sent.
- Workers release the lock before running the text analysis, allowing concurrent processing and task retrieval.
- The **manager** owns and closes the queue exactly once; workers consume IDs until the closed queue is empty.
- A `sync.WaitGroup` waits for every worker to finish. Already accepted tasks are drained during shutdown.
- Tasks may finish in a different order from submission.

## Run and Test

Use **Go 1.27** as required by the course.

```bash
go run .
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

`gofmt -l .` should print nothing. All other checks should succeed.
