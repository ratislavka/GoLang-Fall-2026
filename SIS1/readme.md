# SIS Project - Checkpoint 3

An in-memory text analyzer that counts words, characters (excluding spaces, tabs and newlines), and English vowels. Checkpoint 3 adds an HTTP API, context cancellation, processing timeouts, and graceful shutdown to the Checkpoint 2 worker pool. No external dependencies or database are used.

## Run

Use Go 1.27 (the version in `go.mod`). From the project directory:

```bash
go build ./...
go run .
```

The HTTP server listens on `http://localhost:8080`. Keep it running and use another terminal for the requests below.

## HTTP API

### POST /tasks

Create and submit a text analysis task. The request does not wait for processing to finish.

```bash
curl -i -X POST http://localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"input":"Hello Go world"}'
```

Example response: `202 Accepted`

```json
{"id":1,"status":"Queued"}
```

The response reports the state at acceptance; by the time it arrives the worker may already have finished.

### GET /tasks/{id}

Retrieve the current state and result of a task. Replace `1` with the ID returned by POST.

```bash
curl -i http://localhost:8080/tasks/1
```

Example response: `200 OK`

```json
{"id":1,"status":"Completed","result":{"wordCount":3,"charCount":12,"vowelCount":4}}
```

If processing has not finished, the response contains the ID and status without a result. Failed tasks contain an `error` field instead of a result.

### Errors

| HTTP status | Meaning |
|---|---|
| 400 Bad Request | Empty input, malformed JSON, invalid ID, or request larger than 1 MiB |
| 404 Not Found | Task does not exist |
| 405 Method Not Allowed | Unsupported HTTP method for the route |
| 408 Request Timeout | Request context canceled or deadline exceeded before acceptance |
| 503 Service Unavailable | Queue is full or worker pool is stopping |

Example error: `{"error":"task queue is full"}`. Retry a full-queue request later. Requests that fail before acceptance do not create a task. Data is stored in memory and is lost when the server exits.

## How the worker pool works

```text
POST /tasks -> CreateAndSubmit -> bounded queue -> 2 workers -> task map
GET /tasks/{id} -------------------------------------------> task map
```

- `Start(2, 3)` launches 2 reusable workers and a buffered channel with room for 3 waiting task IDs. There must be at least 2 workers and a positive queue capacity.
- `CreateAndSubmit` validates input, assigns a unique ID and submits the task atomically. It returns immediately when the queue is full and does not store a rejected task.
- `SubmitTask` remains available for existing tasks created with `CreateTask`. A rejected submission of an existing task leaves that task Pending, so it may be submitted again later.
- Workers take IDs from the shared queue and call the existing text analyzer. A `sync.RWMutex` protects the map, IDs, task states and queue lifecycle. Workers release the lock during processing. The queue send and closure use the same lock, preventing sends to a closed channel.
- `GetTask` returns a copy of the task under a read lock. Tasks can finish in any order.

### Task lifecycle

`Pending -> Queued -> Processing -> Completed` or `Failed`.

Pending means created but not submitted. Queued means accepted. Processing means a worker is working on the task. Completed has a result; Failed has an error. Duplicate or invalid submissions are rejected. The original synchronous `ProcessTask` method is still supported before the worker pool is started (`Pending -> Processing -> Completed/Failed`).

## Cancellation and timeouts

The POST handler passes `r.Context()` into `CreateAndSubmit`. A canceled request is rejected if cancellation is observed before acceptance. Once accepted, a task belongs to the worker pool and no longer depends on the HTTP request context.

Each processing operation uses `context.WithTimeout` with a 5-second deadline. `TextProcessor.ProcessContext` checks cancellation during analysis. If canceled or timed out, processing saves a Failed status and error instead of a successful result. The manager uses a separate background context shared by workers, not the request context.

The optional `ContextProcessor` interface keeps older `Processor` implementations and tests compatible. Only context-aware processors can be interrupted cooperatively while inside their processing function; the actual application uses the context-aware text analyzer.

## Graceful shutdown

Press Ctrl+C (or send SIGTERM to the compiled program).

1. `signal.NotifyContext` detects the signal.
2. The application creates a 10-second shutdown deadline and calls `BeginShutdown` to stop submissions and close the queue safely.
3. `server.Shutdown` stops accepting HTTP connections and waits for active requests; workers continue draining the queue at the same time.
4. Each worker exits after the queue is empty. A `sync.WaitGroup` tracks worker completion, and a `done` channel signals that all workers have finished.
5. `manager.Shutdown` waits for `done` or the deadline. Normal shutdown preserves all accepted results until exit. If the deadline expires, remaining processing is canceled, the HTTP server is forcibly closed if necessary, and the timeout is logged. Completion is not guaranteed after a shutdown timeout.

The original blocking `Stop` remains available and is safe to call repeatedly.

## Files

- `main.go`: HTTP server startup, OS signals and shutdown coordination.
- `api.go`: HTTP routes, JSON and response codes.
- `task/manager.go`: task storage, worker pool, context deadlines and shutdown.
- `task/processor.go`: original text analysis with cancellation checks.
- `task/task.go`: task model, validation and status transitions.
- `task/task_test.go`, `task/concurrency_test.go`: original Checkpoint 1 and 2 tests.
- `api_test.go`, `task/context_test.go`: new Checkpoint 3 tests.

## Automated tests

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

`gofmt -l .` should print nothing. Tests cover the original functionality, HTTP requests and errors, concurrent requests, asynchronous processing, full queues, cancellation, processing timeouts, graceful shutdown and rejection after shutdown. Synchronization in concurrency tests uses channels and wait groups, not arbitrary sleeps.
