package bq2es

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/GlobalFishingWatch/gfw-tool/internal/common"
	"github.com/GlobalFishingWatch/gfw-tool/types"
)

type fakeES struct {
	mu          sync.Mutex
	bulkSizes   []int // docs per bulk request
	bulkBytes   []int
	ids         map[string]int
	count       int64
	settings    map[string]interface{} // index settings returned by GET _settings
	putBodies   []string
	refreshes   int32
	bulkRefresh []string
}

func newFakeES() *fakeES {
	return &fakeES{ids: map[string]int{}, settings: map[string]interface{}{}}
}

func (f *fakeES) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/_bulk"):
			body, _ := io.ReadAll(r.Body)
			lines := strings.Split(strings.TrimRight(string(body), "\n"), "\n")
			docs := len(lines) / 2
			items := make([]string, 0, docs)
			f.mu.Lock()
			f.bulkSizes = append(f.bulkSizes, docs)
			f.bulkBytes = append(f.bulkBytes, len(body))
			f.bulkRefresh = append(f.bulkRefresh, r.URL.Query().Get("refresh"))
			for i := 0; i < len(lines); i += 2 {
				var meta struct {
					Index struct {
						ID string `json:"_id"`
					} `json:"index"`
				}
				_ = json.Unmarshal([]byte(lines[i]), &meta)
				f.ids[meta.Index.ID]++
				items = append(items, `{"index":{"status":201}}`)
			}
			f.mu.Unlock()
			_, _ = w.Write([]byte(`{"errors":false,"items":[` + strings.Join(items, ",") + `]}`))
		case strings.HasSuffix(r.URL.Path, "/_count"):
			_, _ = w.Write([]byte(`{"count":` + itoa(atomic.LoadInt64(&f.count)) + `}`))
		case strings.HasSuffix(r.URL.Path, "/_settings") && r.Method == http.MethodGet:
			flat := map[string]interface{}{}
			for k, v := range f.settings {
				flat[k] = v
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"idx": map[string]interface{}{"settings": flat}})
		case strings.HasSuffix(r.URL.Path, "/_settings") && r.Method == http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			f.mu.Lock()
			f.putBodies = append(f.putBodies, string(body))
			f.mu.Unlock()
			_, _ = w.Write([]byte(`{"acknowledged":true}`))
		case strings.HasSuffix(r.URL.Path, "/_refresh"):
			atomic.AddInt32(&f.refreshes, 1)
			_, _ = w.Write([]byte(`{"_shards":{"failed":0}}`))
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, 500)
		}
	})
}

func itoa(n int64) string { b, _ := json.Marshal(n); return string(b) }

func resetCounters() {
	atomic.StoreInt64(&currentBatch, 0)
	atomic.StoreInt64(&totalItemsImported, 0)
	atomic.StoreInt64(&totalItemsIndexed, 0)
}

func runImport(t *testing.T, f *fakeES, docs int, opts loadOptions) {
	t.Helper()
	resetCounters()
	srv := httptest.NewServer(f.handler())
	defer srv.Close()
	client := common.ElasticSearchCreateLoadClient(srv.URL, opts.bulkThreads)

	ch := make(chan map[string]bigquery.Value, 100)
	go func() {
		for i := 0; i < docs; i++ {
			ch <- map[string]bigquery.Value{"id": "doc-" + itoa(int64(i)), "payload": strings.Repeat("x", 100)}
		}
		close(ch)
	}()
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < opts.bulkThreads; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			importBulk(client, srv.URL, "idx", "append", "", "", "", opts, start, ch)
		}()
	}
	wg.Wait()
}

// Every document is delivered exactly once and batches respect the doc limit.
func TestImportBulkSplitsByDocs(t *testing.T) {
	f := newFakeES()
	runImport(t, f, 1050, loadOptions{bulkThreads: 4, bulkMaxDocs: 100, bulkMaxBytes: 1 << 30})
	if len(f.ids) != 1050 {
		t.Fatalf("expected 1050 distinct docs, got %d", len(f.ids))
	}
	for id, n := range f.ids {
		if n != 1 {
			t.Fatalf("doc %s indexed %d times", id, n)
		}
	}
	for _, s := range f.bulkSizes {
		if s > 100 {
			t.Fatalf("batch with %d docs exceeds the limit", s)
		}
	}
	if got := atomic.LoadInt64(&totalItemsIndexed); got != 1050 {
		t.Fatalf("totalItemsIndexed=%d", got)
	}
	for _, r := range f.bulkRefresh {
		if r != "false" {
			t.Fatalf("bulk must not refresh, got refresh=%q", r)
		}
	}
}

// With a small byte limit batches are flushed by size even if the doc limit is not reached.
func TestImportBulkSplitsByBytes(t *testing.T) {
	f := newFakeES()
	runImport(t, f, 500, loadOptions{bulkThreads: 2, bulkMaxDocs: 100000, bulkMaxBytes: 5000})
	if len(f.ids) != 500 {
		t.Fatalf("expected 500 docs, got %d", len(f.ids))
	}
	if len(f.bulkSizes) < 10 {
		t.Fatalf("expected many small batches, got %d", len(f.bulkSizes))
	}
	for _, b := range f.bulkBytes {
		// one doc (~170 bytes) of slack over the limit is expected: we flush after crossing it.
		if b > 5000+400 {
			t.Fatalf("batch of %d bytes is far over the 5000 limit", b)
		}
	}
}

func TestRelaxIndexSettingsRestoresOriginals(t *testing.T) {
	f := newFakeES()
	f.settings["index.refresh_interval"] = "30s" // explicit; replicas left at the cluster default
	srv := httptest.NewServer(f.handler())
	defer srv.Close()
	client := common.ElasticSearchCreateLoadClient(srv.URL, 2)

	restore := relaxIndexSettings(client, "idx", loadOptions{tuneIndex: true})
	if len(f.putBodies) != 1 || !strings.Contains(f.putBodies[0], `"refresh_interval":"-1"`) ||
		!strings.Contains(f.putBodies[0], `"number_of_replicas":"0"`) {
		t.Fatalf("settings were not relaxed: %v", f.putBodies)
	}
	restore()
	if len(f.putBodies) != 2 {
		t.Fatalf("expected a restore PUT, got %v", f.putBodies)
	}
	// explicit value restored, unset value reset to the default (null)
	if !strings.Contains(f.putBodies[1], `"refresh_interval":"30s"`) ||
		!strings.Contains(f.putBodies[1], `"number_of_replicas":null`) {
		t.Fatalf("wrong restore body: %s", f.putBodies[1])
	}
	if atomic.LoadInt32(&f.refreshes) != 1 {
		t.Fatalf("index must be refreshed after restoring")
	}
}

func TestRelaxIndexSettingsSkipsNonEmptyOrDisabled(t *testing.T) {
	f := newFakeES()
	srv := httptest.NewServer(f.handler())
	defer srv.Close()
	client := common.ElasticSearchCreateLoadClient(srv.URL, 2)

	atomic.StoreInt64(&f.count, 10) // index already has data: do not touch it
	relaxIndexSettings(client, "idx", loadOptions{tuneIndex: true})()
	atomic.StoreInt64(&f.count, 0)
	relaxIndexSettings(client, "idx", loadOptions{tuneIndex: false})()
	if len(f.putBodies) != 0 || f.refreshes != 0 {
		t.Fatalf("settings must not be modified: %v", f.putBodies)
	}
}

func TestLoadOptions(t *testing.T) {
	t.Setenv(envReadWorkers, "")
	t.Setenv(envBulkMaxMB, "")
	t.Setenv(envTuneIndex, "")
	o := newLoadOptions(types.BQ2ESImportConfig{})
	if o.readWorkers != defaultReadWorkers || o.bulkThreads != defaultBulkThreads ||
		o.bulkMaxBytes != defaultBulkMaxMB*1024*1024 || !o.tuneIndex ||
		o.inflight == nil || o.inflight.max != defaultMaxInflightMB*1024*1024 || o.maxRetries != defaultBulkRetries {
		t.Fatalf("unexpected defaults: %+v", o)
	}
	o = newLoadOptions(types.BQ2ESImportConfig{ReadWorkers: 3, BulkMaxDocs: 7})
	if o.readWorkers != 3 || o.bulkMaxDocs != 7 {
		t.Fatalf("config values ignored: %+v", o)
	}
	t.Setenv(envReadWorkers, "1")
	t.Setenv(envTuneIndex, "false")
	o = newLoadOptions(types.BQ2ESImportConfig{ReadWorkers: 3})
	if o.readWorkers != 1 || o.tuneIndex {
		t.Fatalf("env must override the config: %+v", o)
	}
}
