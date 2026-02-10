package function

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"

	"cloud.google.com/go/storage"
	"github.com/GoogleCloudPlatform/functions-framework-go/functions"
	"github.com/cloudevents/sdk-go/v2/event"
	"google.golang.org/api/iterator"
)

func init() {
	functions.CloudEvent("ProcessPDFEvent", processPDFEvent)
}

const (
	bucketName    = "filo-exam-content"
	previewFolder = "preview/"
)

// Config holds configuration.
type Config struct {
	BucketName    string
	PreviewFolder string
	BQEnabled     bool
	BQProject     string
	BQDataset     string
	BQTable       string
}

func loadConfig() Config {
	return Config{
		BucketName:    bucketName,
		PreviewFolder: previewFolder,
		BQEnabled:     os.Getenv("BQ_ENABLED") == "true",
		BQProject:     os.Getenv("BQ_PROJECT"),
		BQDataset:     envOrDefault("BQ_DATASET", "pdf_processing"),
		BQTable:       envOrDefault("BQ_TABLE", "failures"),
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// GCSEvent is the payload for a GCS CloudEvent.
type GCSEvent struct {
	Bucket string `json:"bucket"`
	Name   string `json:"name"`
}

// processPDFEvent handles a single GCS object finalized event.
func processPDFEvent(ctx context.Context, e event.Event) error {
	var gcsEvent GCSEvent
	if err := e.DataAs(&gcsEvent); err != nil {
		return fmt.Errorf("event.DataAs: %w", err)
	}

	cfg := loadConfig()

	// Skip files in the preview folder to avoid endless recursion.
	if strings.HasPrefix(gcsEvent.Name, cfg.PreviewFolder) {
		log.Printf("Skipping %s: inside preview folder", gcsEvent.Name)
		return nil
	}

	if !strings.HasSuffix(strings.ToLower(gcsEvent.Name), ".pdf") {
		log.Printf("Skipping %s: not a PDF file", gcsEvent.Name)
		return nil
	}

	gcsClient, err := storage.NewClient(ctx)
	if err != nil {
		return fmt.Errorf("storage.NewClient: %w", err)
	}
	defer gcsClient.Close()

	// Check if already processed.
	obj := gcsClient.Bucket(gcsEvent.Bucket).Object(gcsEvent.Name)
	attrs, err := obj.Attrs(ctx)
	if err != nil {
		return fmt.Errorf("object.Attrs: %w", err)
	}
	if attrs.Metadata != nil && (attrs.Metadata["preview-generated"] == "true" || attrs.Metadata["processed"] == "true") {
		log.Printf("Skipping %s: already processed or is a preview file", gcsEvent.Name)
		return nil
	}

	processor := NewProcessor(gcsClient, cfg)
	if err := processor.ProcessFile(ctx, gcsEvent.Bucket, gcsEvent.Name); err != nil {
		log.Printf("ERROR processing %s: %v", gcsEvent.Name, err)
		processor.LogFailure(ctx, gcsEvent.Bucket, gcsEvent.Name, err)
		// Return nil to avoid automatic retries for permanent failures.
		// The failure is tracked in BigQuery for manual review.
		return nil
	}

	log.Printf("Successfully processed %s", gcsEvent.Name)
	return nil
}

// BatchResult holds the result of a batch processing run.
type BatchResult struct {
	Total     int      `json:"total"`
	Processed int      `json:"processed"`
	Skipped   int      `json:"skipped"`
	Failed    int      `json:"failed"`
	Errors    []string `json:"errors,omitempty"`
}

// processPDFBatch handles an HTTP request to batch-process all PDFs in the source folder.
func processPDFBatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	cfg := loadConfig()

	if cfg.BucketName == "" {
		http.Error(w, "BUCKET_NAME environment variable not set", http.StatusInternalServerError)
		return
	}

	gcsClient, err := storage.NewClient(ctx)
	if err != nil {
		http.Error(w, fmt.Sprintf("storage.NewClient: %v", err), http.StatusInternalServerError)
		return
	}
	defer gcsClient.Close()

	processor := NewProcessor(gcsClient, cfg)
	bucket := gcsClient.Bucket(cfg.BucketName)

	// List all PDF files in the bucket, excluding the preview folder.
	var files []string
	it := bucket.Objects(ctx, nil)
	for {
		attrs, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			http.Error(w, fmt.Sprintf("listing objects: %v", err), http.StatusInternalServerError)
			return
		}
		if strings.HasPrefix(attrs.Name, cfg.PreviewFolder) {
			continue
		}
		if strings.HasSuffix(strings.ToLower(attrs.Name), ".pdf") {
			files = append(files, attrs.Name)
		}
	}

	result := BatchResult{Total: len(files)}
	var mu sync.Mutex

	// Process files with bounded concurrency.
	const maxConcurrency = 10
	sem := make(chan struct{}, maxConcurrency)
	var wg sync.WaitGroup

	for _, file := range files {
		// Check if already processed.
		obj := bucket.Object(file)
		attrs, err := obj.Attrs(ctx)
		if err != nil {
			mu.Lock()
			result.Failed++
			result.Errors = append(result.Errors, fmt.Sprintf("%s: %v", file, err))
			mu.Unlock()
			continue
		}
		if attrs.Metadata != nil && (attrs.Metadata["preview-generated"] == "true" || attrs.Metadata["processed"] == "true") {
			mu.Lock()
			result.Skipped++
			mu.Unlock()
			continue
		}

		wg.Add(1)
		sem <- struct{}{}
		go func(f string) {
			defer wg.Done()
			defer func() { <-sem }()

			if err := processor.ProcessFile(ctx, cfg.BucketName, f); err != nil {
				log.Printf("ERROR processing %s: %v", f, err)
				processor.LogFailure(ctx, cfg.BucketName, f, err)
				mu.Lock()
				result.Failed++
				result.Errors = append(result.Errors, fmt.Sprintf("%s: %v", f, err))
				mu.Unlock()
				return
			}
			mu.Lock()
			result.Processed++
			mu.Unlock()
		}(file)
	}

	wg.Wait()

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(result); err != nil {
		log.Printf("encoding response: %v", err)
	}
}

// previewPath computes an obfuscated preview object path from the original file path.
// Format: preview/{sha256_of_original_path}_{random_3_chars}_preview.pdf
func previewPath(cfg Config, originalPath string) string {
	// Hash the full object path so original filename is not readable.
	hash := sha256.Sum256([]byte(originalPath))
	hashStr := hex.EncodeToString(hash[:16]) // 32 hex chars

	// Generate a 3-character random suffix.
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	suffix := make([]byte, 3)
	for i := range suffix {
		suffix[i] = charset[rand.Intn(len(charset))]
	}

	return fmt.Sprintf("%s%s_%s_preview.pdf", cfg.PreviewFolder, hashStr, string(suffix))
}
