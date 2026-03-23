package queue

import (
	"context"
	"fmt"
	"sync"

	"github.com/Chandn-R/stream-processor/pkg/models"
)

// Queue manages a fixed-size job queue.
// It uses a Go channel for job storage and supports concurrent access.
type Queue struct {
	jobs    chan *models.Job
	maxSize int
	closed  bool
	mu      sync.Mutex
}

// NewQueue creates a new job queue with the given capacity.
func NewQueue(capacity int) *Queue {
	return &Queue{
		jobs:    make(chan *models.Job, capacity),
		maxSize: capacity,
		closed:  false,
	}
}

// Add adds a job to the queue.
// Returns error if queue is full or closed.
func (q *Queue) Add(job *models.Job) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.IsClosed() {
		return fmt.Errorf("queue is closed")
	}

	select {
	case q.jobs <- job:
		return nil
	default:
		return fmt.Errorf("queue is full")
	}
}

// Pop retrieves the next job from the queue.
// Blocks until a job is available or context is cancelled.
func (q *Queue) Pop(ctx context.Context) (*models.Job, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case job := <-q.jobs:
		if job == nil {
			return nil, fmt.Errorf("queue is closed")
		}
		return job, nil
	}
}

// Len returns the current number of jobs in the queue.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.jobs)
}

// Close closes the queue and prevents new jobs from being added.
func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return fmt.Errorf("queue is already closed")
	}
	q.closed = true
	close(q.jobs)
	return nil
}

// IsClosed checks if the queue is closed.
func (q *Queue) IsClosed() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed
}
