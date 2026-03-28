package server

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	processorpb "github.com/Chandn-R/stream-processor/api/proto/processor/v1"
	"github.com/Chandn-R/stream-processor/internal/checkpoint"
	"github.com/Chandn-R/stream-processor/internal/queue"
	"github.com/Chandn-R/stream-processor/pkg/models"
)

// Config holds configuration for the server.
type Config struct {
	// ChunkSize is the maximum size of each file chunk in bytes.
	ChunkSize int64

	// TempDir is the directory to store temporary files during processing.
	TempDir string

	// MaxQueueSize is the maximum number of jobs in the queue.
	MaxQueueSize int
}

// Server implements the FileProcessor gRPC service.
// It handles file uploads and coordinates with workers for processing.
type Server struct {
	// Embed UnimplementedFileProcessorServer (required by gRPC)
	processorpb.UnimplementedFileProcessorServer

	// queue is the job queue where processed jobs are stored.
	queue *queue.Queue

	// checkpointMgr manages checkpoints in Redis.
	checkpointMgr *checkpoint.Manager

	// tempDir is the directory for storing temporary files.
	tempDir string

	// chunkSize is the maximum chunk size for uploads.
	chunkSize int64

	// logger logs server events.
	logger *log.Logger

	// db is the database connection
	// db *database.DB
}

// NewServer creates a new FileProcessor gRPC server.
func NewServer(cfg Config, jobQueue *queue.Queue, checkpointMgr *checkpoint.Manager, logger *log.Logger) *Server {
	return &Server{
		queue:         jobQueue,
		checkpointMgr: checkpointMgr,
		tempDir:       cfg.TempDir,
		chunkSize:     cfg.ChunkSize,
		logger:        logger,
	}
}

// saveChunk saves a file chunk to temporary storage and returns the file path
func (s *Server) saveChunk(fileID string, chunkNumber int, data []byte) (string, error) {
	// Create filename: /tmp/fileID_chunk_1, /tmp/fileID_chunk_2, etc
	filename := filepath.Join(s.tempDir, fmt.Sprintf("%s_chunk_%d", fileID, chunkNumber))

	// Open file in append mode (create if not exists)
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		s.logger.Printf("failed to open file %s: %v", filename, err)
		return "", fmt.Errorf("failed to open chunk file: %w", err)
	}
	defer file.Close()

	// Write chunk data to file
	_, err = file.Write(data)
	if err != nil {
		s.logger.Printf("failed to write to file %s: %v", filename, err)
		return "", fmt.Errorf("failed to write chunk data: %w", err)
	}

	s.logger.Printf("saved chunk %d for file %s (%d bytes)", chunkNumber, fileID, len(data))
	return filename, nil
}

// sendProgressUpdate sends a progress update to the client via gRPC stream.
func (s *Server) sendProgressUpdate(stream processorpb.FileProcessor_ProcessFileServer, progress int, status string, errorMsg string, fileID string) error {
	// Create ProcessingUpdate message
	update := &processorpb.ProcessingUpdate{
		ProgressPercent: int32(progress),
		Status:          status,
		ErrorMessage:    errorMsg,
		OutputUrls:      []string{}, // Will be populated when complete
		FileId:          fileID,
	}

	// Send update to client
	err := stream.Send(update)
	if err != nil {
		s.logger.Printf("failed to send progress update: %v", err)
		return fmt.Errorf("failed to send progress update: %w", err)
	}

	s.logger.Printf("sent progress update: %d%% - %s", progress, status)
	return nil
}

// ProcessFile handles the complete file upload and processing workflow.
// Receives file chunks from client, stores them, creates a job, and streams progress updates.
func (s *Server) ProcessFile(stream processorpb.FileProcessor_ProcessFileServer) error {
	ctx := stream.Context()

	var fileID string
	var totalChunks int32
	var fileName string
	var totalSize int64
	receivedChunks := 0

	s.logger.Print("ProcessFile: starting file upload handler")

	// STEP 1: Receive all chunks from client
	for {
		// Receive chunk from client
		chunk, err := stream.Recv()
		if err == io.EOF {
			// All chunks received
			s.logger.Printf("ProcessFile: all chunks received (%d chunks)", receivedChunks)
			break
		}
		if err != nil {
			s.logger.Printf("ProcessFile: error receiving chunk: %v", err)
			return fmt.Errorf("failed to receive chunk: %w", err)
		}

		// On first chunk, generate file ID and extract metadata
		if fileID == "" {
			fileID = generateUniqueID()
			totalChunks = chunk.TotalChunks
			fileName = chunk.FileName

			s.logger.Printf("ProcessFile: started upload for file %s (ID: %s, total chunks: %d)", fileName, fileID, totalChunks)

			// Send initial progress to client
			err := s.sendProgressUpdate(stream, 5, "uploading", "", fileID)
			if err != nil {
				return err
			}
		}

		// Save chunk to disk
		_, err = s.saveChunk(fileID, int(chunk.ChunkNumber), chunk.Data)
		if err != nil {
			s.logger.Printf("ProcessFile: failed to save chunk: %v", err)
			return err
		}

		receivedChunks++
		totalSize += int64(len(chunk.Data))

		// Calculate upload progress (0-30% is upload phase)
		uploadProgress := int((chunk.ChunkNumber * 30) / totalChunks)
		err = s.sendProgressUpdate(stream, uploadProgress, "uploading", "", fileID)
		if err != nil {
			return err
		}
	}

	// STEP 2: Create Job after all chunks received
	s.logger.Printf("ProcessFile: creating job for file %s", fileID)

	job := &models.Job{
		ID:            fileID,
		Filename:      fileName,
		FilePath:      filepath.Join(s.tempDir, fileID),
		FileSize:      totalSize,
		FileType:      "unknown", // Will be detected during processing
		MimeType:      "unknown", // Will be detected during processing
		Status:        "pending",
		CreatedAt:     time.Now(),
		Progress:      30, // Upload complete (30%)
		CheckpointKey: fmt.Sprintf("checkpoint:%s", fileID),
	}

	// STEP 3: Add job to queue
	err := s.queue.Add(job)
	if err != nil {
		s.logger.Printf("ProcessFile: failed to add job to queue: %v", err)
		errMsg := fmt.Sprintf("Failed to queue job: %v", err)
		s.sendProgressUpdate(stream, 30, "failed", errMsg, fileID)
		return fmt.Errorf("failed to add job to queue: %w", err)
	}

	s.logger.Printf("ProcessFile: job added to queue (ID: %s)", fileID)

	// Send progress update that upload is complete
	err = s.sendProgressUpdate(stream, 30, "queued", "", fileID)
	if err != nil {
		return err
	}

	// STEP 4: Listen for progress updates from checkpoint manager
	s.logger.Printf("ProcessFile: monitoring processing progress for file %s", fileID)

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	lastProgress := 30              // Start from upload complete
	maxWaitTime := 30 * time.Minute // Max 30 minutes to process
	startTime := time.Now()

	for {
		select {
		case <-ctx.Done():
			// Client cancelled
			s.logger.Printf("ProcessFile: client cancelled (file %s)", fileID)
			return ctx.Err()

		case <-time.After(maxWaitTime):
			// Timeout waiting for processing to complete
			s.logger.Printf("ProcessFile: timeout waiting for processing (file %s)", fileID)
			s.sendProgressUpdate(stream, lastProgress, "timeout", "Processing took too long", fileID)
			return fmt.Errorf("processing timeout for file %s", fileID)

		case <-ticker.C:
			// Check progress
			checkpoint, err := s.checkpointMgr.LoadCheckpoint(ctx, fileID)
			if err != nil {
				// Checkpoint not created yet (processing hasn't started)
				continue
			}

			// Send current progress to client
			currentProgress := checkpoint.Progress
			if currentProgress != lastProgress {
				err := s.sendProgressUpdate(stream, currentProgress, "processing", "", fileID)
				if err != nil {
					return err
				}
				lastProgress = currentProgress
			}

			// If processing complete, break out of loop
			if currentProgress >= 100 {
				s.logger.Printf("ProcessFile: processing complete for file %s", fileID)
				break
			}
		}
	}

	// STEP 5: Send final completion update to client
	s.logger.Printf("ProcessFile: sending final completion update for file %s", fileID)

	err = s.sendProgressUpdate(stream, 100, "completed", "", fileID)
	if err != nil {
		return err
	}

	s.logger.Printf("ProcessFile: file %s processed successfully (total time: %v)", fileID, time.Since(startTime))
	return nil
}

// generateUniqueID generates a unique file ID.
// Uses timestamp and random component for uniqueness.
func generateUniqueID() string {
	return fmt.Sprintf("file-%d", time.Now().UnixNano())
}
