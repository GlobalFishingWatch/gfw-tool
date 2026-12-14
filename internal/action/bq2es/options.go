package bq2es

import (
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/GlobalFishingWatch/gfw-tool/types"
)

// Defaults. Each one can be overridden through the BQ2ESImportConfig fields (0 = default) or,
// for operational tuning without a code change, through the environment variables below.
const (
	defaultReadWorkers = 8
	defaultReadChunk   = 20000
	defaultBulkThreads = 15
	defaultBulkMaxDocs = 10000
	defaultBulkMaxMB   = 10
)

const (
	envReadWorkers = "GFW_BQ2ES_READ_WORKERS" // 1 = old sequential reader
	envReadChunk   = "GFW_BQ2ES_READ_CHUNK_ROWS"
	envBulkThreads = "GFW_BQ2ES_BULK_THREADS"
	envBulkMaxDocs = "GFW_BQ2ES_BULK_MAX_DOCS"
	envBulkMaxMB   = "GFW_BQ2ES_BULK_MAX_MB"
	envTuneIndex   = "GFW_BQ2ES_TUNE_INDEX" // false = do not touch the index settings
)

type loadOptions struct {
	readWorkers  int
	readChunk    uint64
	bulkThreads  int
	bulkMaxDocs  int
	bulkMaxBytes int
	tuneIndex    bool
}

func positiveInt(configValue int, envName string, def int) int {
	if v := strings.TrimSpace(os.Getenv(envName)); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			log.Fatalf("→ ES →→ %s must be a positive integer, got %q", envName, v)
		}
		return n
	}
	if configValue > 0 {
		return configValue
	}
	return def
}

func newLoadOptions(params types.BQ2ESImportConfig) loadOptions {
	opts := loadOptions{
		readWorkers:  positiveInt(params.ReadWorkers, envReadWorkers, defaultReadWorkers),
		readChunk:    uint64(positiveInt(params.ReadChunkRows, envReadChunk, defaultReadChunk)),
		bulkThreads:  positiveInt(params.BulkThreads, envBulkThreads, defaultBulkThreads),
		bulkMaxDocs:  positiveInt(params.BulkMaxDocs, envBulkMaxDocs, defaultBulkMaxDocs),
		bulkMaxBytes: positiveInt(params.BulkMaxMB, envBulkMaxMB, defaultBulkMaxMB) * 1024 * 1024,
		tuneIndex:    true,
	}
	if v := strings.TrimSpace(os.Getenv(envTuneIndex)); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			log.Fatalf("→ ES →→ %s must be a boolean, got %q", envTuneIndex, v)
		}
		opts.tuneIndex = b
	}
	return opts
}
