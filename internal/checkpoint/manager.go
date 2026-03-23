package checkpoint

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Checkpoint represents the processing state that can be resumed.
type Checkpoint struct {
	// FileID is the unique identifier of the file being processed.
	FileID string `json:"file_id"`

	// Progress is the current processing progress as a percentage (0-100).
	Progress int `json:"progress"`

	// LastCompletedStep is the last processing step that completed successfully.
	LastCompletedStep string `json:"last_completed_step"`

	// CompletedItems is a list of items that have been processed.
	CompletedItems []string `json:"completed_items"`

	// SavedAt is the time when this checkpoint was saved.
	SavedAt time.Time `json:"saved_at"`
}

// Manager handles checkpoint operations with Redis.
// It saves and loads processing state for job resumption.
type Manager struct {
	client *redis.Client
}

// NewManager creates a new checkpoint manager.
// redisClient should be an active Redis connection.
func NewManager(redisClient *redis.Client) *Manager {
	return &Manager{
		client: redisClient,
	}
}

// SaveCheckpoint saves the checkpoint state to Redis.
func (m *Manager) SaveCheckpoint(ctx context.Context, fileID string, cp *Checkpoint) error {
	cp.SavedAt = time.Now()

	jsonData, err := json.Marshal(cp)
	if err != nil {
		return fmt.Errorf("failed to marshal checkpoint: %w", err)
	}

	key := m.checkpointKey(fileID)
	err = m.client.Set(ctx, key, jsonData, 24*time.Hour).Err()
	if err != nil {
		return fmt.Errorf("failed to save checkpoint: %w", err)
	}

	return nil
}

// LoadCheckpoint loads the checkpoint state from Redis.
func (m *Manager) LoadCheckpoint(ctx context.Context, fileID string) (*Checkpoint, error) {
	key := m.checkpointKey(fileID)
	checkpoint, err := m.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, fmt.Errorf("checkpoint not found")
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load checkpoint: %w", err)
	}

	var cp Checkpoint
	err = json.Unmarshal([]byte(checkpoint), &cp)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal checkpoint: %w", err)
	}

	return &cp, nil
}

// UpdateProgress updates only the progress percentage in Redis.
// This is faster than saving the entire checkpoint.
func (m *Manager) UpdateProgress(ctx context.Context, fileID string, progress int) error {
	cp, err := m.LoadCheckpoint(ctx, fileID)
	if err != nil {
		return err
	}

	cp.Progress = progress
	return m.SaveCheckpoint(ctx, fileID, cp)
}

// DeleteCheckpoint removes the checkpoint from Redis.
// Called after job completes successfully.
func (m *Manager) DeleteCheckpoint(ctx context.Context, fileID string) error {
	key := m.checkpointKey(fileID)
	err := m.client.Del(ctx, key).Err()
	if err != nil {
		return fmt.Errorf("failed to delete checkpoint: %w", err)
	}
	return nil
}

// CheckpointExists checks if a checkpoint exists for the given fileID.
// Useful for determining if a job can be resumed.
func (m *Manager) CheckpointExists(ctx context.Context, fileID string) (bool, error) {
	key := m.checkpointKey(fileID)
	val, err := m.client.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("failed to check checkpoint: %w", err)
	}
	return val == 1, nil
}

// checkpointKey generates the Redis key for a checkpoint.
func (m *Manager) checkpointKey(fileID string) string {
	return fmt.Sprintf("checkpoint:%s", fileID)
}
