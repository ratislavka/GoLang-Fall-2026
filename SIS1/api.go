package main

import (
	"SIS1/task"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
)

type taskResponse struct {
	ID     int          `json:"id"`
	Status string       `json:"status"`
	Result *task.Result `json:"result,omitempty"`
	Error  string       `json:"error,omitempty"`
}

func newHandler(m *task.Manager) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Input string `json:"input"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		if err := decoder.Decode(&input); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON")
			return
		}
		if decoder.Decode(new(any)) != io.EOF {
			writeError(w, http.StatusBadRequest, "expected one JSON object")
			return
		}
		t, err := m.CreateAndSubmit(r.Context(), input.Input)
		if err != nil {
			status := http.StatusBadRequest
			switch {
			case errors.Is(err, task.ErrQueueFull), errors.Is(err, task.ErrPoolStopped):
				status = http.StatusServiceUnavailable
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				status = http.StatusRequestTimeout
			}
			writeError(w, status, err.Error())
			return
		}
		writeJSON(w, http.StatusAccepted, taskResponse{ID: t.ID, Status: t.Status})
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil || id < 1 {
			writeError(w, http.StatusBadRequest, "invalid task ID")
			return
		}
		t, err := m.GetTask(id)
		if err != nil {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		response := taskResponse{ID: t.ID, Status: t.Status, Error: t.Error}
		if t.Status == task.StatusCompleted {
			response.Result = &t.Result
		}
		writeJSON(w, http.StatusOK, response)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
