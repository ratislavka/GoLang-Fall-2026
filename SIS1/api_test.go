package main

import (
	"SIS1/task"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func testManager(t *testing.T, p task.Processor, capacity int) *task.Manager {
	t.Helper()
	m := task.NewManager(p)
	if err := m.Start(2, capacity); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Stop)
	return m
}

func request(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func response(t *testing.T, w *httptest.ResponseRecorder, status int) taskResponse {
	t.Helper()
	if w.Code != status || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("expected JSON %d, got %d: %s", status, w.Code, w.Body.String())
	}
	var got taskResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestHTTPCreateAndRetrieve(t *testing.T) {
	m := testManager(t, task.TextProcessor{}, 3)
	h := newHandler(m)
	created := response(t, request(h, "POST", "/tasks", `{"input":"Hello Go world"}`), 202)
	if created.ID != 1 || created.Status != task.StatusQueued || created.Result != nil {
		t.Fatalf("unexpected creation response: %+v", created)
	}
	m.Stop()
	got := response(t, request(h, "GET", "/tasks/1", ""), 200)
	want := task.Result{WordCount: 3, CharCount: 12, VowelCount: 4}
	if got.ID != 1 || got.Status != task.StatusCompleted || got.Result == nil || *got.Result != want {
		t.Fatalf("unexpected result: %+v", got)
	}
}

func TestHTTPErrors(t *testing.T) {
	m := testManager(t, task.TextProcessor{}, 3)
	h := newHandler(m)
	for _, body := range []string{`{"input":" "}`, `{}`, `{"input":`, `{"input":1}`, `{"input":"text"} {}`} {
		got := response(t, request(h, "POST", "/tasks", body), 400)
		if got.Error == "" {
			t.Errorf("missing error for %q", body)
		}
	}
	for _, tc := range []struct {
		path   string
		status int
	}{{"/tasks/999", 404}, {"/tasks/abc", 400}} {
		if got := response(t, request(h, "GET", tc.path, ""), tc.status); got.Error == "" {
			t.Errorf("missing error for %s", tc.path)
		}
	}
	if w := request(h, "DELETE", "/tasks/1", ""); w.Code != 405 {
		t.Errorf("expected 405, got %d", w.Code)
	}
	r := httptest.NewRequest("POST", "/tasks", strings.NewReader(`{"input":"valid"}`))
	ctx, cancel := context.WithCancel(r.Context())
	cancel()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r.WithContext(ctx))
	if got := response(t, w, 408); got.Error != context.Canceled.Error() {
		t.Fatalf("unexpected cancellation response: %+v", got)
	}
	if _, err := m.GetTask(1); err == nil {
		t.Fatal("invalid/canceled requests must not create tasks")
	}
}

type blockingProcessor struct {
	started chan struct{}
	release chan struct{}
}

func (p blockingProcessor) Process(input string) (task.Result, error) {
	return p.ProcessContext(context.Background(), input)
}

func (p blockingProcessor) ProcessContext(ctx context.Context, input string) (task.Result, error) {
	select {
	case p.started <- struct{}{}:
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
	select {
	case <-p.release:
		return (task.TextProcessor{}).ProcessContext(ctx, input)
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
}

func blockedManager(t *testing.T) (*task.Manager, blockingProcessor, func()) {
	t.Helper()
	p := blockingProcessor{make(chan struct{}, 4), make(chan struct{})}
	m := testManager(t, p, 1)
	var once sync.Once
	unblock := func() { once.Do(func() { close(p.release) }) }
	t.Cleanup(unblock)
	return m, p, unblock
}

func waitStarted(t *testing.T, p blockingProcessor) {
	t.Helper()
	select {
	case <-p.started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start")
	}
}

func TestHTTPAsyncAndFullQueue(t *testing.T) {
	m, p, unblock := blockedManager(t)
	h := newHandler(m)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest("POST", "/tasks", strings.NewReader(`{"input":"one two"}`))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r.WithContext(ctx))
	first := response(t, w, 202)
	waitStarted(t, p)
	cancel() // An accepted task must survive the request ending.
	second := response(t, request(h, "POST", "/tasks", `{"input":"two"}`), 202)
	waitStarted(t, p)
	third := response(t, request(h, "POST", "/tasks", `{"input":"three"}`), 202)
	if got := response(t, request(h, "GET", fmt.Sprintf("/tasks/%d", first.ID), ""), 200); got.Status != task.StatusProcessing || got.Result != nil {
		t.Fatalf("expected active task, got %+v", got)
	}
	if got := response(t, request(h, "GET", fmt.Sprintf("/tasks/%d", third.ID), ""), 200); got.Status != task.StatusQueued {
		t.Fatalf("expected queued task, got %+v", got)
	}
	if got := response(t, request(h, "POST", "/tasks", `{"input":"four"}`), 503); got.Error != task.ErrQueueFull.Error() {
		t.Fatalf("expected full queue error, got %+v", got)
	}
	if _, err := m.GetTask(4); err == nil {
		t.Fatal("rejected HTTP submission left an orphan task")
	}
	unblock()
	m.Stop()
	for _, id := range []int{first.ID, second.ID, third.ID} {
		got := response(t, request(h, "GET", fmt.Sprintf("/tasks/%d", id), ""), 200)
		if got.Status != task.StatusCompleted || got.Result == nil {
			t.Fatalf("task %d not completed: %+v", id, got)
		}
	}
}

func TestConcurrentHTTPRequests(t *testing.T) {
	m := testManager(t, task.TextProcessor{}, 30)
	h := newHandler(m)
	var wg sync.WaitGroup
	ids := make(chan int, 30)
	for i := 0; i < cap(ids); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := request(h, "POST", "/tasks", `{"input":"one two"}`)
			var got taskResponse
			if w.Code != 202 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.ID == 0 {
				t.Errorf("invalid creation: %d %s", w.Code, w.Body.String())
				return
			}
			ids <- got.ID
			w = request(h, "GET", fmt.Sprintf("/tasks/%d", got.ID), "")
			var found taskResponse
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &found) != nil || found.ID != got.ID {
				t.Errorf("invalid retrieval: %d %s", w.Code, w.Body.String())
			}
		}()
	}
	wg.Wait()
	close(ids)
	m.Stop()
	seen := make(map[int]bool)
	for id := range ids {
		got, err := m.GetTask(id)
		if seen[id] || err != nil || got.Status != task.StatusCompleted || got.Result.WordCount != 2 {
			t.Errorf("bad task %d: %+v, %v", id, got, err)
		}
		seen[id] = true
	}
	if len(seen) != 30 {
		t.Errorf("expected 30 unique IDs, got %d", len(seen))
	}
}

func TestGracefulHTTPShutdown(t *testing.T) {
	m, p, unblock := blockedManager(t)
	h := newHandler(m)
	server := httptest.NewServer(h)
	defer server.Close()
	for i := 0; i < 3; i++ {
		response(t, request(h, "POST", "/tasks", `{"input":"one two"}`), 202)
		if i < 2 {
			waitStarted(t, p)
		}
	}
	began := make(chan struct{})
	server.Config.RegisterOnShutdown(func() { close(began) })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- shutdown(ctx, server.Config, m) }()
	select {
	case <-began:
	case <-ctx.Done():
		t.Fatal("shutdown did not start")
	}
	if got := response(t, request(h, "POST", "/tasks", `{"input":"new"}`), 503); got.Error != task.ErrPoolStopped.Error() {
		t.Fatalf("expected shutdown rejection, got %+v", got)
	}
	select {
	case err := <-done:
		t.Fatalf("shutdown returned before workers finished: %v", err)
	default:
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("shutdown did not finish")
	}
	for id := 1; id <= 3; id++ {
		got, err := m.GetTask(id)
		if err != nil || got.Status != task.StatusCompleted {
			t.Fatalf("accepted task lost: %+v %v", got, err)
		}
	}
	if resp, err := server.Client().Get(server.URL + "/tasks/1"); err == nil {
		resp.Body.Close()
		t.Fatal("HTTP server still accepts connections after shutdown")
	}
}
