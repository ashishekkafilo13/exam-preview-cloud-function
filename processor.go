package function

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"cloud.google.com/go/storage"
	"github.com/pdfcpu/pdfcpu/pkg/api"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/model"
)

// Processor handles PDF preview generation.
type Processor struct {
	gcsClient    *storage.Client
	cfg          Config
	failureStore *FailureStore
}

// NewProcessor creates a new Processor instance.
func NewProcessor(gcsClient *storage.Client, cfg Config) *Processor {
	return &Processor{
		gcsClient:    gcsClient,
		cfg:          cfg,
		failureStore: NewFailureStore(cfg),
	}
}

// ProcessFile downloads a PDF, extracts the first page, uploads the preview,
// and updates metadata on both original and preview objects.
func (p *Processor) ProcessFile(ctx context.Context, bucket, objectPath string) error {
	// 1. Download the PDF to a temp file.
	srcFile, err := p.downloadToTemp(ctx, bucket, objectPath)
	if err != nil {
		return fmt.Errorf("download [stage=download]: %w", err)
	}
	defer os.Remove(srcFile)

	// 2. Extract the first page using pdfcpu.
	previewFile, err := p.extractFirstPage(srcFile)
	if err != nil {
		return fmt.Errorf("extract first page [stage=extract]: %w", err)
	}
	defer os.Remove(previewFile)

	// 3. Upload the preview PDF.
	destPath := previewPath(p.cfg, objectPath)
	now := time.Now().UTC().Format(time.RFC3339)

	previewMetadata := map[string]string{
		"source-file":  fmt.Sprintf("gs://%s/%s", bucket, objectPath),
		"generated-at": now,
		"processed":    "true",
	}

	if err := p.uploadFile(ctx, bucket, destPath, previewFile, previewMetadata); err != nil {
		return fmt.Errorf("upload preview [stage=upload]: %w", err)
	}

	// 4. Update original file metadata with preview location.
	previewLocation := fmt.Sprintf("gs://%s/%s", bucket, destPath)
	originalMetadata := map[string]string{
		"preview-generated":    "true",
		"preview-location":     previewLocation,
		"preview-generated-at": now,
	}

	if err := p.updateMetadata(ctx, bucket, objectPath, originalMetadata); err != nil {
		return fmt.Errorf("update original metadata [stage=metadata]: %w", err)
	}

	return nil
}

// downloadToTemp downloads a GCS object to a temporary file and returns the file path.
func (p *Processor) downloadToTemp(ctx context.Context, bucket, objectPath string) (string, error) {
	tmpFile, err := os.CreateTemp("", "pdf-preview-*.pdf")
	if err != nil {
		return "", fmt.Errorf("create temp file: %w", err)
	}

	reader, err := p.gcsClient.Bucket(bucket).Object(objectPath).NewReader(ctx)
	if err != nil {
		tmpFile.Close()
		os.Remove(tmpFile.Name())
		return "", fmt.Errorf("create reader for %s: %w", objectPath, err)
	}
	defer reader.Close()

	if _, err := io.Copy(tmpFile, reader); err != nil {
		tmpFile.Close()
		os.Remove(tmpFile.Name())
		return "", fmt.Errorf("download %s: %w", objectPath, err)
	}

	if err := tmpFile.Close(); err != nil {
		os.Remove(tmpFile.Name())
		return "", fmt.Errorf("close temp file: %w", err)
	}

	return tmpFile.Name(), nil
}

// extractFirstPage extracts page 1 from the source PDF and writes it to a new temp file.
func (p *Processor) extractFirstPage(srcPath string) (string, error) {
	outFile, err := os.CreateTemp("", "pdf-preview-out-*.pdf")
	if err != nil {
		return "", fmt.Errorf("create output temp file: %w", err)
	}
	outPath := outFile.Name()
	outFile.Close()

	// Use pdfcpu to trim the PDF to just the first page.
	// TrimFile keeps only the specified pages.
	conf := model.NewDefaultConfiguration()
	if err := api.TrimFile(srcPath, outPath, []string{"1"}, conf); err != nil {
		os.Remove(outPath)
		return "", fmt.Errorf("pdfcpu trim: %w", err)
	}

	return outPath, nil
}

// uploadFile uploads a local file to GCS with the given metadata.
func (p *Processor) uploadFile(ctx context.Context, bucket, objectPath, localPath string, metadata map[string]string) error {
	f, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("open local file: %w", err)
	}
	defer f.Close()

	obj := p.gcsClient.Bucket(bucket).Object(objectPath)
	writer := obj.NewWriter(ctx)
	writer.ContentType = "application/pdf"
	writer.Metadata = metadata

	if _, err := io.Copy(writer, f); err != nil {
		writer.Close()
		return fmt.Errorf("upload to %s: %w", objectPath, err)
	}

	if err := writer.Close(); err != nil {
		return fmt.Errorf("close writer for %s: %w", objectPath, err)
	}

	return nil
}

// updateMetadata merges new metadata into the existing object metadata.
func (p *Processor) updateMetadata(ctx context.Context, bucket, objectPath string, newMetadata map[string]string) error {
	obj := p.gcsClient.Bucket(bucket).Object(objectPath)

	attrs, err := obj.Attrs(ctx)
	if err != nil {
		return fmt.Errorf("get attrs for %s: %w", objectPath, err)
	}

	merged := make(map[string]string)
	for k, v := range attrs.Metadata {
		merged[k] = v
	}
	for k, v := range newMetadata {
		merged[k] = v
	}

	uattrs := storage.ObjectAttrsToUpdate{Metadata: merged}
	if _, err := obj.Update(ctx, uattrs); err != nil {
		return fmt.Errorf("update metadata for %s: %w", objectPath, err)
	}

	return nil
}

// LogFailure records a processing failure as metadata on the original file,
// and optionally to BigQuery if BQ_ENABLED=true.
func (p *Processor) LogFailure(ctx context.Context, bucket, objectPath string, processErr error) {
	stage := extractStage(processErr)

	// Always set error metadata on the original file for visibility.
	errMetadata := map[string]string{
		"processing-error":       processErr.Error(),
		"processing-error-stage": stage,
		"processing-error-at":    time.Now().UTC().Format(time.RFC3339),
	}
	if err := p.updateMetadata(ctx, bucket, objectPath, errMetadata); err != nil {
		log.Printf("WARNING: failed to set error metadata on %s: %v", objectPath, err)
	}

	// Optionally log to BigQuery.
	if !p.cfg.BQEnabled {
		log.Printf("BQ tracking disabled, skipping BigQuery insert for %s", objectPath)
		return
	}

	filePath := fmt.Sprintf("gs://%s/%s", bucket, objectPath)
	if err := p.failureStore.Insert(ctx, filePath, processErr.Error(), stage); err != nil {
		log.Printf("CRITICAL: failed to log failure to BigQuery for %s: %v (original error: %v)", objectPath, err, processErr)
	}
}

// extractStage parses the error stage from the error message format "[stage=xxx]".
func extractStage(err error) string {
	msg := err.Error()
	const prefix = "[stage="
	idx := 0
	for i := range msg {
		if i+len(prefix) <= len(msg) && msg[i:i+len(prefix)] == prefix {
			idx = i + len(prefix)
			break
		}
	}
	if idx == 0 {
		return "unknown"
	}
	end := idx
	for end < len(msg) && msg[end] != ']' {
		end++
	}
	if end >= len(msg) {
		return "unknown"
	}
	return msg[idx:end]
}
