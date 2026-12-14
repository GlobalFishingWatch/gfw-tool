package bq2es

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/GlobalFishingWatch/gfw-tool/internal/common"
)

// pressureES is a fake Elasticsearch that rejects with 429 like its indexing pressure does.
type pressureES struct {
	mu            sync.Mutex
	accepted      map[string]int // times each id was indexed
	sent          map[string]int // times each id was received
	bulkRequests  int
	rejectDocs    func(id string, timesSeen int) bool // per-item 429
	rejectRequest func(requestNumber int) bool        // whole request 429
	delay         time.Duration
	inflight      int64
	maxInflight   int64
}

func newPressureES() *pressureES {
	return &pressureES{accepted: map[string]int{}, sent: map[string]int{}}
}

func (f *pressureES) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		if !strings.HasSuffix(r.URL.Path, "/_bulk") {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		body, _ := io.ReadAll(r.Body)
		cur := atomic.AddInt64(&f.inflight, int64(len(body)))
		for {
			old := atomic.LoadInt64(&f.maxInflight)
			if cur <= old || atomic.CompareAndSwapInt64(&f.maxInflight, old, cur) {
				break
			}
		}
		if f.delay > 0 {
			time.Sleep(f.delay)
		}
		atomic.AddInt64(&f.inflight, -int64(len(body)))

		f.mu.Lock()
		f.bulkRequests++
		n := f.bulkRequests
		if f.rejectRequest != nil && f.rejectRequest(n) {
			f.mu.Unlock()
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"type":"es_rejected_execution_exception","reason":"test"},"status":429}`))
			return
		}
		lines := strings.Split(strings.TrimRight(string(body), "\n"), "\n")
		items := make([]string, 0, len(lines)/2)
		for i := 0; i < len(lines); i += 2 {
			id := strings.Split(strings.Split(lines[i], `"_id": "`)[1], `"`)[0]
			f.sent[id]++
			if f.rejectDocs != nil && f.rejectDocs(id, f.sent[id]) {
				items = append(items, `{"index":{"status":429,"error":{"type":"es_rejected_execution_exception","reason":"test"}}}`)
				continue
			}
			f.accepted[id]++
			items = append(items, `{"index":{"status":201}}`)
		}
		f.mu.Unlock()
		_, _ = w.Write([]byte(`{"errors":true,"items":[` + strings.Join(items, ",") + `]}`))
	})
}

func runPressureImport(t *testing.T, f *pressureES, docs int, opts loadOptions) {
	t.Helper()
	resetCounters()
	atomic.StoreInt64(&totalItemsRetried, 0)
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

func fastRetryOpts(o loadOptions) loadOptions {
	o.maxRetries = 8
	o.retryBase = time.Millisecond
	o.retryMax = 5 * time.Millisecond
	return o
}

// Only the documents rejected with 429 are sent again, and each one ends up indexed once.
func TestRejectedDocumentsAreRetriedOnly(t *testing.T) {
	f := newPressureES()
	f.rejectDocs = func(id string, seen int) bool { return strings.HasSuffix(id, "7") && seen <= 2 }
	runPressureImport(t, f, 500, fastRetryOpts(loadOptions{bulkThreads: 4, bulkMaxDocs: 50, bulkMaxBytes: 1 << 30}))

	if len(f.accepted) != 500 {
		t.Fatalf("expected 500 indexed docs, got %d", len(f.accepted))
	}
	for id, n := range f.accepted {
		if n != 1 {
			t.Fatalf("doc %s indexed %d times", id, n)
		}
		want := 1
		if strings.HasSuffix(id, "7") {
			want = 3 // rejected twice, accepted the third time
		}
		if f.sent[id] != want {
			t.Fatalf("doc %s sent %d times, want %d", id, f.sent[id], want)
		}
	}
	if got := atomic.LoadInt64(&totalItemsIndexed); got != 500 {
		t.Fatalf("totalItemsIndexed = %d, want 500", got)
	}
	if got := atomic.LoadInt64(&totalItemsRetried); got != 100 { // 50 docs ending in 7 x 2 retries
		t.Fatalf("totalItemsRetried = %d, want 100", got)
	}
}

// A request rejected as a whole (429) is retried with all its documents.
func TestWholeRequestRejectionIsRetried(t *testing.T) {
	f := newPressureES()
	f.rejectRequest = func(n int) bool { return n <= 3 }
	runPressureImport(t, f, 200, fastRetryOpts(loadOptions{bulkThreads: 2, bulkMaxDocs: 50, bulkMaxBytes: 1 << 30}))
	if len(f.accepted) != 200 {
		t.Fatalf("expected 200 indexed docs, got %d", len(f.accepted))
	}
	for id, n := range f.accepted {
		if n != 1 {
			t.Fatalf("doc %s indexed %d times", id, n)
		}
	}
}

// The bytes in flight never exceed the limiter even with many threads.
func TestInflightBytesAreBounded(t *testing.T) {
	f := newPressureES()
	f.delay = 5 * time.Millisecond
	const limit = 4000
	opts := loadOptions{bulkThreads: 12, bulkMaxDocs: 10, bulkMaxBytes: 1 << 30, inflight: newByteLimiter(limit)}
	runPressureImport(t, f, 600, fastRetryOpts(opts))
	if len(f.accepted) != 600 {
		t.Fatalf("expected 600 indexed docs, got %d", len(f.accepted))
	}
	if max := atomic.LoadInt64(&f.maxInflight); max > limit {
		t.Fatalf("bytes in flight reached %d, above the limit %d", max, limit)
	}
}

func TestByteLimiterOversizedRequestProceedsAlone(t *testing.T) {
	l := newByteLimiter(5)
	done := make(chan int64, 1)
	go func() { done <- l.acquire(100) }()
	select {
	case got := <-done:
		if got != 5 {
			t.Fatalf("acquire(100) reserved %d, want the whole limit (5)", got)
		}
		l.release(got)
	case <-time.After(2 * time.Second):
		t.Fatal("an oversized request blocked forever")
	}
	var nilLimiter *byteLimiter
	nilLimiter.release(nilLimiter.acquire(1 << 30)) // a nil limiter does not limit
}

func TestRetryDelayGrowsAndIsCapped(t *testing.T) {
	base, max := 100*time.Millisecond, 800*time.Millisecond
	for attempt, wantCenter := range []time.Duration{100, 200, 400, 800, 800, 800} {
		center := wantCenter * time.Millisecond
		for i := 0; i < 50; i++ {
			d := retryDelay(attempt, base, max)
			if d < center/2 || d > center*3/2 {
				t.Fatalf("attempt %d: delay %s outside +-50%% of %s", attempt, d, center)
			}
		}
	}
}

func TestSelectDocs(t *testing.T) {
	payload := []byte("aa" + "bbbb" + "c" + "dd")
	ends := []int{2, 6, 7, 9}
	out, newEnds := selectDocs(payload, ends, []int{1, 3})
	if string(out) != "bbbbdd" || len(newEnds) != 2 || newEnds[0] != 4 || newEnds[1] != 6 {
		t.Fatalf("unexpected selection: %q %v", out, newEnds)
	}
	out, newEnds = selectDocs(payload, ends, []int{0})
	if string(out) != "aa" || newEnds[0] != 2 {
		t.Fatalf("unexpected selection of the first doc: %q %v", out, newEnds)
	}
}

const exhaustedChildEnv = "GFW_TEST_RETRY_EXHAUSTED_CHILD"

// Child process: Elasticsearch rejects the same document forever, so the retries run out.
func TestRetryExhaustedChild(t *testing.T) {
	if os.Getenv(exhaustedChildEnv) != "1" {
		t.Skip("only runs as a child of TestRetriesAreLimited")
	}
	onErrorAction = "keep"
	f := newPressureES()
	f.rejectDocs = func(id string, seen int) bool { return true }
	opts := fastRetryOpts(loadOptions{bulkThreads: 1, bulkMaxDocs: 10, bulkMaxBytes: 1 << 30})
	opts.maxRetries = 2
	runPressureImport(t, f, 10, opts)
}

func TestRetriesAreLimited(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestRetryExhaustedChild$")
	cmd.Env = append(os.Environ(), exhaustedChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected the child process to fail when the retries run out\n%s", out)
	}
	if !strings.Contains(string(out), "still rejected after 2 retries") {
		t.Fatalf("the exhausted retries were not reported:\n%s", out)
	}
}
