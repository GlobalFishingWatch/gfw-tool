package bq2es

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/GlobalFishingWatch/gfw-tool/internal/common"
)

const failureChildEnv = "GFW_TEST_BULK_FAILURE_CHILD"

// Child process: every bulk is rejected (429) and the index delete only works once, like when
// all the bulk threads fail together. executeBulk ends the process with log.Fatalf.
func TestBulkFailureChild(t *testing.T) {
	if os.Getenv(failureChildEnv) != "1" {
		t.Skip("only runs as a child of TestBulkFailureReportsCauseBeforeExit")
	}
	var deletes int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete:
			if atomic.AddInt32(&deletes, 1) == 1 {
				w.Write([]byte(`{"acknowledged":true}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"error":{"type":"index_not_found_exception"},"status":404}`))
		case strings.HasSuffix(r.URL.Path, "/_bulk"):
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"error":{"type":"es_rejected_execution_exception","reason":"rejected by test"},"status":429}`))
		default:
			w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	onErrorAction = "delete"
	client := common.ElasticSearchCreateLoadClient(srv.URL, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			executeBulk(client, srv.URL, "idx", bytes.NewBufferString("{}\n{}\n"), []int{6}, loadOptions{})
		}()
	}
	wg.Wait()
}

// The original ES error must be logged before the cleanup runs, otherwise a concurrent cleanup
// failure can end the process without ever reporting why the load failed.
func TestBulkFailureReportsCauseBeforeExit(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestBulkFailureChild$")
	cmd.Env = append(os.Environ(), failureChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected the child process to exit with an error\n%s", out)
	}
	text := string(out)
	cause := strings.Index(text, "es_rejected_execution_exception")
	cleanup := strings.Index(text, "Deleting index")
	if cause < 0 {
		t.Fatalf("the ES error was not reported:\n%s", text)
	}
	if cleanup >= 0 && cause > cleanup {
		t.Fatalf("the cause was logged after the cleanup started:\n%s", text)
	}
	if !strings.Contains(text, "status 429") {
		t.Fatalf("the HTTP status was not reported:\n%s", text)
	}
}
