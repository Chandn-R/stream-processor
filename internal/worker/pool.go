package worker

import (
	"context"
	"fmt"
	"sync"

	"github.com/Chandn-R/stream-processor/internal/checkpoint"
	"github.com/Chandn-R/stream-processor/internal/queue"
	"github.com/Chandn-R/stream-processor/pkg/models"
)

// ProgressUpdate represents a progress notification from worker.
type ProgressUpdate struct {
	// Progress is the current progress percentage (0-100).
	Progress int

	// Status is the current processing status (e.g., "uploading", "processing").
	Status string

	// Error is the error message if something failed (empty if no error).
	Error string
}

// Pool manages a pool of worker goroutines.
type Pool struct {
	maxWorkers    int
	activeWorkers int
	queue         *queue.Queue
	checkpointStore *checkpoint.Store
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	wg            sync.WaitGroup
}

// NewPool creates a new worker pool with the given capacity.
func NewPool(maxWorkers int, jobQueue *queue.Queue, checkpointMgr *checkpoint.Store) *Pool {
	return &Pool{
		maxWorkers:    maxWorkers,
		activeWorkers: 0,
		queue:         jobQueue,
		checkpointStore: checkpointMgr,
	}
}

// Start starts the worker pool and begins processing jobs.
func (p *Pool) Start(ctx context.Context) error {
	p.ctx, p.cancel = context.WithCancel(ctx)

	for i := 0; i < p.maxWorkers; i++ {
		p.wg.Add(1)
		go p.worker()
	}

	return nil
}

// Stop gracefully shuts down the worker pool.
func (p *Pool) Stop() error {
	p.cancel()
	p.queue.Close()
	p.wg.Wait()

	return nil
}

// GetActiveWorkers returns the current number of active workers.
func (p *Pool) GetActiveWorkers() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.activeWorkers
}

// worker is the main loop for each worker goroutine.
func (p *Pool) worker() {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			return
		default:
			job, err := p.queue.Pop(p.ctx)
			if err != nil {
				return
			}
			if job == nil {
				continue
			}

			p.processJob(job)
		}
	}
}

// processJob processes a single job
func (p *Pool) processJob(job *models.Job) {
	// TODO: Implement processing logic
	fmt.Printf("Processing job: %s\n", job.ID)
}
