// Package job defines the core job model shared by the API, the broker and the workers.
package job

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Status is the lifecycle state of a job.
type Status string

const (
	StatusQueued     Status = "queued"
	StatusProcessing Status = "processing"
	StatusRetrying   Status = "retrying"
	StatusSucceeded  Status = "succeeded"
	StatusDead       Status = "dead"
)

// Job is the unit of work that travels through the queue.
type Job struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
	Attempt        int             `json:"attempt"`      // number of failed attempts so far
	MaxAttempts    int             `json:"max_attempts"` // 0 = use worker default
	LastError      string          `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
}

// New builds a job with sensible defaults. If idempotencyKey is empty the job ID is used,
// which still protects against duplicate *deliveries* of the same message.
func New(jobType string, payload json.RawMessage, idempotencyKey string) *Job {
	id := uuid.NewString()
	if idempotencyKey == "" {
		idempotencyKey = id
	}
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	return &Job{
		ID:             id,
		Type:           jobType,
		Payload:        payload,
		IdempotencyKey: idempotencyKey,
		CreatedAt:      time.Now().UTC(),
	}
}

// Validate checks the fields required to enqueue a job.
func (j *Job) Validate() error {
	switch {
	case j.ID == "":
		return errors.New("job id is required")
	case j.Type == "":
		return errors.New("job type is required")
	case j.IdempotencyKey == "":
		return errors.New("idempotency key is required")
	}
	if len(j.Payload) > 0 && !json.Valid(j.Payload) {
		return errors.New("payload must be valid JSON")
	}
	return nil
}

// Clone returns a deep copy so brokers never share mutable state with callers.
func (j *Job) Clone() *Job {
	c := *j
	c.Payload = append(json.RawMessage(nil), j.Payload...)
	return &c
}

// Record is the externally visible state of a job (GET /v1/jobs/{id}).
type Record struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	Status    Status    `json:"status"`
	Attempt   int       `json:"attempt"`
	LastError string    `json:"last_error,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

// PermanentError marks a failure that must not be retried (bad input, business rule violation).
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return "permanent: " + e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent wraps err so the worker sends the job straight to the DLQ.
func Permanent(err error) error { return &PermanentError{Err: err} }

// IsPermanent reports whether err (or anything it wraps) is a PermanentError.
func IsPermanent(err error) bool {
	var p *PermanentError
	return errors.As(err, &p)
}
