package function

import (
	"context"
	"fmt"
	"time"

	"cloud.google.com/go/bigquery"
)

// FailureRecord represents a row in the BigQuery failures table.
type FailureRecord struct {
	FilePath     string    `bigquery:"file_path"`
	ErrorMessage string    `bigquery:"error_message"`
	ErrorStage   string    `bigquery:"error_stage"`
	Timestamp    time.Time `bigquery:"timestamp"`
	RetryCount   int       `bigquery:"retry_count"`
	Resolved     bool      `bigquery:"resolved"`
}

// FailureStore handles BigQuery operations for failure tracking.
type FailureStore struct {
	cfg Config
}

// NewFailureStore creates a new FailureStore.
func NewFailureStore(cfg Config) *FailureStore {
	return &FailureStore{cfg: cfg}
}

// Insert logs a processing failure to BigQuery.
// Caller should check cfg.BQEnabled before calling.
func (fs *FailureStore) Insert(ctx context.Context, filePath, errMsg, stage string) error {
	if fs.cfg.BQProject == "" {
		return fmt.Errorf("BQ_ENABLED is true but BQ_PROJECT not configured")
	}

	client, err := bigquery.NewClient(ctx, fs.cfg.BQProject)
	if err != nil {
		return fmt.Errorf("bigquery.NewClient: %w", err)
	}
	defer client.Close()

	table := client.Dataset(fs.cfg.BQDataset).Table(fs.cfg.BQTable)
	inserter := table.Inserter()

	record := FailureRecord{
		FilePath:     filePath,
		ErrorMessage: errMsg,
		ErrorStage:   stage,
		Timestamp:    time.Now().UTC(),
		RetryCount:   0,
		Resolved:     false,
	}

	if err := inserter.Put(ctx, []*FailureRecord{&record}); err != nil {
		return fmt.Errorf("inserter.Put: %w", err)
	}

	return nil
}

// BigQuery table schema for reference. Create the table with:
//
//	bq mk --table \
//	  --schema 'file_path:STRING,error_message:STRING,error_stage:STRING,timestamp:TIMESTAMP,retry_count:INT64,resolved:BOOL' \
//	  PROJECT:pdf_processing.failures
