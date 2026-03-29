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
	LastSavedChunk int `json:"last_saved_chunk"`

	// CompletedItems is a list of items that have been processed.
	TotalChunks int `json:"total_chunks"`

	// SavedAt is the time when this checkpoint was saved.
	SavedAt time.Time `json:"saved_at"`
}

// Manager handles checkpoint operations with Redis.
// It saves and loads processing state for job resumption.
type Store struct {
	client *redis.Client
}

// NewManager creates a new checkpoint manager.
// redisClient should be an active Redis connection.
func NewStore(redisClient *redis.Client) *Store {
	return &Store{
		client: redisClient,
	}
}

// SaveCheckpoint saves the checkpoint state to Redis.
func (m *Store) SaveCheckpoint(ctx context.Context, fileID string, cp *Checkpoint) error {
	key := m.CheckpointKey(fileID)
	cp.SavedAt = time.Now()

	jsonData, err := json.Marshal(cp)
	if err != nil {
		return fmt.Errorf("failed to marshal checkpoint: %w", err)
	}

	err = m.client.Set(ctx, key, jsonData, 24*time.Hour).Err()
	if err != nil {
		return fmt.Errorf("failed to create checkpoint: %w", err)
	}

	return nil
}

// LoadCheckpoint loads the checkpoint state from Redis.
func (m *Store) GetCheckpoint(ctx context.Context, fileID string) (*Checkpoint, error) {
	key := m.CheckpointKey(fileID)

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
func (m *Store) UpdateCheckpointProgress(ctx context.Context, fileID string, progress, lastSavedChunk int) error {
	cp, err := m.GetCheckpoint(ctx, fileID)
	if err != nil {
		return err
	}

	if cp.LastSavedChunk >= lastSavedChunk {
		return nil
	}

	cp.LastSavedChunk = lastSavedChunk
	cp.Progress = progress

	return m.SaveCheckpoint(ctx, fileID, cp)
}

// DeleteCheckpoint removes the checkpoint from Redis.
// Called after job completes successfully.
func (m *Store) DeleteCheckpoint(ctx context.Context, fileID string) error {
	key := m.CheckpointKey(fileID)

	err := m.client.Del(ctx, key).Err()
	if err != nil {
		return fmt.Errorf("failed to delete checkpoint: %w", err)
	}
	return nil
}

// CheckpointExists checks if a checkpoint exists for the given fileID.
// Useful for determining if a job can be resumed.
func (m *Store) HasCheckpoint(ctx context.Context, fileID string) (bool, error) {
	key := m.CheckpointKey(fileID)
	val, err := m.client.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("failed to check checkpoint: %w", err)
	}
	return val == 1, nil
}

func (m *Store) CheckpointKey(fileID string) string {
	return "upload:" + fileID
}
