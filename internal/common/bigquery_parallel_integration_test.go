package common

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
)

// Integration test against real BigQuery (reads only, the query scans no tables).
// Run with: GFW_TEST_BQ_PROJECT=<project> go test ./internal/common -run Integration -v
func TestIntegrationParallelReadMatchesSequential(t *testing.T) {
	project := os.Getenv("GFW_TEST_BQ_PROJECT")
	if project == "" {
		t.Skip("GFW_TEST_BQ_PROJECT not set")
	}
	const rows = 300000
	query := `
SELECT
  CAST(x AS STRING) AS id,
  x AS n,
  ['a', CAST(x AS STRING)] AS tags,
  STRUCT(CAST(x AS STRING) AS a, x AS b) AS single,
  ARRAY(SELECT AS STRUCT CONCAT('n', CAST(y AS STRING)) AS name, [x, y] AS years,
        ARRAY(SELECT AS STRUCT CAST(z AS FLOAT64) AS v FROM UNNEST([1, 2]) z) AS inner_list
        FROM UNNEST(GENERATE_ARRAY(1, 3)) y) AS list
FROM UNNEST(GENERATE_ARRAY(1, 300000)) x`

	ctx := context.Background()
	collect := func(ch chan map[string]bigquery.Value) map[string]string {
		out := make(map[string]string, rows)
		for doc := range ch {
			b, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			id := doc["id"].(string)
			if _, dup := out[id]; dup {
				t.Fatalf("duplicated doc %s", id)
			}
			out[id] = string(b)
		}
		return out
	}

	start := time.Now()
	chSeq := make(chan map[string]bigquery.Value, 2000)
	it := BigQueryMakeQuery(ctx, project, query, false, nil)
	go BigQueryParseResultsToJsonCached(it, chSeq)
	seq := collect(chSeq)
	seqDur := time.Since(start)

	start = time.Now()
	chPar := make(chan map[string]bigquery.Value, 2000)
	job := BigQueryRunQuery(ctx, project, query, nil)
	BigQueryParseResultsToJsonParallel(ctx, job, 8, 20000, chPar)
	par := collect(chPar)
	parDur := time.Since(start)

	t.Logf("sequential: %d docs in %s | parallel(8): %d docs in %s", len(seq), seqDur, len(par), parDur)
	if len(seq) != rows || len(par) != rows {
		t.Fatalf("expected %d docs, sequential=%d parallel=%d", rows, len(seq), len(par))
	}
	for id, want := range seq {
		if par[id] != want {
			t.Fatalf("doc %s differs:\nseq %s\npar %s", id, want, par[id])
		}
	}
}
