package common

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

// Several bulk threads can fail at the same time and all run the on-error action. Deleting an
// index that is already gone (404) must not exit the process (log.Fatalf would kill this test).
func TestOnErrorActionToleratesMissingIndex(t *testing.T) {
	var deletes int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			if atomic.AddInt32(&deletes, 1) == 1 {
				w.Write([]byte(`{"acknowledged":true}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"error":{"type":"index_not_found_exception"},"status":404}`))
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ElasticSearchExecuteOnErrorAction(srv.URL, "idx", "delete", "")
		}()
	}
	wg.Wait()

	if got := atomic.LoadInt32(&deletes); got != 8 {
		t.Fatalf("expected 8 delete requests, got %d", got)
	}
}
