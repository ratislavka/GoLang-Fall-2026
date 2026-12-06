package task

import (
	"errors"
	"strings"
)

const (
	StatusPending    = "Pending"
	StatusQueued     = "Queued"
	StatusProcessing = "Processing"
	StatusCompleted  = "Completed"
	StatusFailed     = "Failed"
)

type Result struct {
	WordCount  int `json:"wordCount"`
	CharCount  int `json:"charCount"`
	VowelCount int `json:"vowelCount"`
}

type Task struct {
	ID     int
	Input  string
	Status string
	Result Result
	Error  string
}

func (t Task) Validate() error {
	if strings.TrimSpace(t.Input) == "" {
		return errors.New("input text cannot be empty")
	}
	return nil
}

func (t *Task) UpdateStatus(newStatus string) error {
	valid := (t.Status == StatusPending && (newStatus == StatusQueued || newStatus == StatusProcessing)) ||
		(t.Status == StatusQueued && newStatus == StatusProcessing) ||
		(t.Status == StatusProcessing && (newStatus == StatusCompleted || newStatus == StatusFailed))
	if !valid {
		return errors.New("invalid status transition from " + t.Status + " to " + newStatus)
	}
	t.Status = newStatus
	return nil
}
