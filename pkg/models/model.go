package models

import "time"

type Job struct {
	// ID is the Unique identifier for this job
	ID string `json:"id"`

	// Filename is the Original filename (e.g., "video.mp4")
	Filename string `json:"filename"`

	// FilePath is the Path where chunks are saved temporarily
	FilePath string `json:"file_path"`

	// FileSize is size of the file in bytes
	FileSize int64 `json:"file_size"`

	// Filetype is the type of the file (e.g., "image", "video", "document")
	FileType string `json:"file_type"`

	// MimeType is the MIME type (e.g., "video/mp4", "image/jpeg")
	MimeType string `json:"mime_type"`

	// Status is uploading status of the file (e.g., "pending", "processing", "completed", "failed")
	Status string `json:"status"`

	// CreatedAt is the time when this job was created
	CreatedAt time.Time `json:"created_at"`

	// Progress is the uploading progress percentage (e.g., 0-100)
	Progress int `json:"progress"`

	// Error is the error message if processing failed (empty if no error)
	Error string `json:"error,omitempty"`

	// CheckpointKey is the Redis key used to store and resume processing checkpoints
	CheckpointKey string `json:"checkpoint_key"`
}
