package bq2es

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/dustin/go-humanize"
	"io"
	"log"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/GlobalFishingWatch/gfw-tool/internal/common"
	"github.com/GlobalFishingWatch/gfw-tool/types"
	"github.com/GlobalFishingWatch/gfw-tool/utils"
	"github.com/elastic/go-elasticsearch/v8"
)

var onErrorAction string
var temporalIndexName string

// Shared by all the bulk workers, always accessed through sync/atomic.
var currentBatch int64
var totalItemsImported int64
var totalItemsIndexed int64
var totalItemsRetried int64

func ExportBigQueryToElasticSearch(params types.BQ2ESImportConfig) {

	validateFlags(params)

	ctx := context.Background()
	opts := newLoadOptions(params)

	onErrorAction = params.OnError

	indexExists := common.ElasticSearchCheckIfIndexExists(params.ElasticSearchUrl, params.IndexName)
	if indexExists == true && onErrorAction == "reindex" {
		log.Println("→ Reindexing index to avoid losing data")
		temporalIndexName = params.IndexName + "-" + time.Now().UTC().Format("2006-01-02") + "-reindexed"
		common.ElasticSearchReindex(params.ElasticSearchUrl, params.IndexName, temporalIndexName)
	}

	ch := make(chan map[string]bigquery.Value, 2000)

	log.Println("→ Getting results from big query")
	getResultsFromBigQuery(ctx, params.ProjectId, params.Query, params.Labels, opts, ch)

	log.Println("→ Importing results to elasticsearch (Bulk)")
	if strings.TrimRight(params.ImportMode, "\n") == "recreate" {
		common.ElasticSearchRecreateIndex(params.ElasticSearchUrl, params.IndexName)
	}

	esClient := common.ElasticSearchCreateLoadClient(params.ElasticSearchUrl, opts.bulkThreads)
	restoreSettings := relaxIndexSettings(esClient, params.IndexName, opts)

	var wg sync.WaitGroup

	log.Println("→ ES →→ Importing data to ElasticSearch")
	log.Printf("→ ES →→ Opening [%d] threads", opts.bulkThreads)
	log.Printf(
		"→ ES →→ Bulk size [%d] documents or [%s], whichever comes first",
		opts.bulkMaxDocs, humanize.Bytes(uint64(opts.bulkMaxBytes)),
	)
	log.Println(strings.Repeat("▁", 65))
	start := time.Now().UTC()
	createPreReport(opts.bulkMaxDocs, start)
	for i := 0; i < opts.bulkThreads; i++ {
		wg.Add(1)
		go func(wg *sync.WaitGroup, ch chan map[string]bigquery.Value) {
			importBulk(esClient, params.ElasticSearchUrl, params.IndexName, params.ImportMode, params.Normalize, params.NormalizedPropertyName, params.NormalizeEndpoint, opts, start, ch)
			wg.Done()
		}(&wg, ch)
	}
	wg.Wait()

	restoreSettings()

	indexed := atomic.LoadInt64(&totalItemsIndexed)
	elapsed := time.Since(start)
	log.Printf(
		"→ ES →→ TOTAL: indexed [%s] documents in %s (%s docs/sec overall), [%s] document sends retried after a 429",
		humanize.Comma(indexed),
		elapsed.Truncate(time.Millisecond),
		humanize.Comma(int64(float64(indexed)/elapsed.Seconds())),
		humanize.Comma(atomic.LoadInt64(&totalItemsRetried)),
	)
}

// relaxIndexSettings disables the refresh and the replicas of a fresh (empty) index while it is
// bulk loaded and returns a function that restores the original values and refreshes the index.
// It never fails the load: if anything goes wrong the settings are simply left untouched.
func relaxIndexSettings(client *elasticsearch.Client, indexName string, opts loadOptions) func() {
	noop := func() {}
	if !opts.tuneIndex {
		log.Println("→ ES →→ Index tuning during the load is disabled")
		return noop
	}
	count, err := common.ElasticSearchCountDocs(client, indexName)
	if err != nil || count > 0 {
		// Only tune new indices: an index that already holds data may be serving queries.
		log.Printf("→ ES →→ Index tuning skipped (docs=%d, err=%v)", count, err)
		return noop
	}
	original, err := common.ElasticSearchGetLoadSettings(client, indexName)
	if err != nil {
		log.Printf("→ ES →→ Index tuning skipped, cannot read the settings: %v", err)
		return noop
	}
	off, zero := "-1", "0"
	if err := common.ElasticSearchPutLoadSettings(client, indexName, &off, &zero); err != nil {
		log.Printf("→ ES →→ Index tuning skipped, cannot relax the settings: %v", err)
		return noop
	}
	log.Println("→ ES →→ Index settings relaxed for the load: refresh_interval=-1, number_of_replicas=0")
	return func() {
		if err := common.ElasticSearchPutLoadSettings(client, indexName, original.RefreshInterval, original.NumReplicas); err != nil {
			log.Fatalf("→ ES →→ Cannot restore the index settings (refresh_interval/number_of_replicas): %v", err)
		}
		if err := common.ElasticSearchRefresh(client, indexName); err != nil {
			log.Fatalf("→ ES →→ Cannot refresh the index: %v", err)
		}
		log.Println("→ ES →→ Index settings restored and index refreshed")
	}
}

func validateFlags(params types.BQ2ESImportConfig) {

	utils.ValidateUrl(params.ElasticSearchUrl)

	if strings.TrimRight(params.ImportMode, "\n") != "recreate" && strings.TrimRight(params.ImportMode, "\n") != "append" {
		log.Fatalln("--import-mode should equal to 'recreate' or 'append'")
	}
	if strings.TrimRight(params.OnError, "\n") != "delete" && strings.TrimRight(params.OnError, "\n") != "keep" && strings.TrimRight(params.OnError, "\n") != "reindex" {
		log.Fatalln("--on-error should equal to 'delete', 'keep' or 'reindex'")
	}

	if strings.TrimRight(params.Normalize, "\n") != "" && strings.TrimRight(params.NormalizeEndpoint, "\n") == "" {
		log.Fatalln("if you set the flag normalized, you must to set the normalize endpoint")
	}

	if strings.TrimRight(params.Normalize, "\n") != "" && strings.TrimRight(params.NormalizedPropertyName, "\n") == "" {
		log.Fatalln("if you set the flag normalized, you must to set the normalize property name")
	}

}

// BigQuery Functions
func getResultsFromBigQuery(
	ctx context.Context,
	projectId string,
	query string,
	labels map[string]string,
	opts loadOptions,
	ch chan map[string]bigquery.Value,
) {
	if opts.readWorkers <= 1 {
		iterator := common.BigQueryMakeQuery(ctx, projectId, query, false, labels)
		go common.BigQueryParseResultsToJsonCached(iterator, ch)
		return
	}
	job := common.BigQueryRunQuery(ctx, projectId, query, labels)
	common.BigQueryParseResultsToJsonParallel(ctx, job, opts.readWorkers, opts.readChunk, ch)
}

// Elastic Search Functions
func importBulk(
	client *elasticsearch.Client,
	elasticsearchUrl string,
	indexName string,
	importMode string,
	normalize string,
	normalizePropertyName string,
	normalizeEndpoint string,
	opts loadOptions,
	start time.Time,
	ch chan map[string]bigquery.Value,
) {

	var (
		buf        bytes.Buffer
		offsets    []int
		numItems   int
		numErrors  int
		numIndexed int
	)

	flush := func() {
		errors, indexed := executeBulk(client, elasticsearchUrl, indexName, &buf, offsets, opts)
		numErrors += errors
		numIndexed += indexed
		numItems = 0
		offsets = nil
		buf = bytes.Buffer{}
	}

	for doc := range ch {

		if strings.TrimRight(normalize, "\n") != "" {
			if len(strings.Split(normalize, ".")) == 1 && doc[normalize] == nil {
				// log.Printf("The property %v does not exist on the documents", normalize)
				doc[normalizePropertyName] = ""
			} else {
				normalizePropertyValue(
					doc,
					normalize,
					normalizePropertyName,
					normalizeEndpoint,
				)
			}
		}
		preparePayload(&buf, doc)
		offsets = append(offsets, buf.Len())
		numItems++
		if numItems >= opts.bulkMaxDocs || buf.Len() >= opts.bulkMaxBytes {
			flush()
		}
	}

	if numItems > 0 {
		flush()
	}

	createReport(start, numErrors, numIndexed)
}

func normalizePropertyValue(
	doc map[string]bigquery.Value,
	normalize string,
	normalizePropertyName string,
	normalizeEndpoint string,
) {

	var (
		requestBody map[string]string
		jsonStr     []byte
		err         error
		req         *http.Request
		resp        *http.Response
	)

	normalizeSplit := strings.Split(normalize, ".")

	if len(normalizeSplit) > 2 {
		log.Fatalf("The property %s has more than 2 levels", normalize)
	}
	firstLevelValue := doc[normalizeSplit[0]]

	if firstLevelValue == nil {
		doc[normalizePropertyName] = ""
		return
	}

	// Check if the value is of type []map[string]bigquery.Value
	if reflect.TypeOf(firstLevelValue) == reflect.TypeOf([]map[string]bigquery.Value{}) {
		for _, value := range firstLevelValue.([]map[string]bigquery.Value) {
			normalizePropertyValue(value, normalizeSplit[1], normalizePropertyName, normalizeEndpoint)
		}
		return
	}
	requestBody = map[string]string{
		"type":  normalize,
		"value": doc[normalize].(string),
	}
	jsonStr, err = json.Marshal(requestBody)
	if err != nil {
		doc[normalizePropertyName] = doc[normalize].(string)
	} else {
		client := &http.Client{}

		req, err = http.NewRequest("POST", normalizeEndpoint, bytes.NewBuffer(jsonStr))
		req.Header.Set("Content-Type", "application/json")
		resp, err = client.Do(req)
		if err != nil {
			log.Fatalf("Error normalizing property %s: %s", normalize, err)
		}

		if resp.StatusCode != 200 {
			doc[normalizePropertyName] = doc[normalize].(string)
		} else {
			var responseParsed = types.NormalizeResponse{}
			err = json.NewDecoder(resp.Body).Decode(&responseParsed)
			if err != nil {
				log.Printf("Error normalizing the property %s. Error: %s", normalize, err)
				doc[normalizePropertyName] = doc[normalize].(string)
			} else {
				normalizePropertySplit := strings.Split(normalizePropertyName, ".")
				doc[normalizePropertySplit[len(normalizePropertySplit)-1]] = responseParsed.Result
			}
		}
		resp.Body.Close()
	}
}

// executeBulk sends one bulk request. offsets holds, for each document in buf, the offset where
// its bytes (action line + source line) end. Documents rejected by Elasticsearch with 429 (its
// indexing pressure limit) are retried with exponential backoff; every other error ends the
// process, after running the on-error action.
func executeBulk(
	client *elasticsearch.Client,
	elasticsearchUrl string,
	indexName string,
	buf *bytes.Buffer,
	offsets []int,
	opts loadOptions,
) (int, int) {
	var (
		numErrors  int
		numIndexed int
	)
	numDocs := len(offsets)
	batch := atomic.AddInt64(&currentBatch, 1)
	atomic.AddInt64(&totalItemsImported, int64(numDocs))
	log.Printf("Batch [%d] docs=%d size=%s", batch, numDocs, humanize.Bytes(uint64(buf.Len())))

	payload := buf.Bytes()
	ends := offsets
	for attempt := 0; ; attempt++ {
		reserved := opts.inflight.acquire(int64(len(payload)))
		res, err := common.ElasticSearchExecuteBulkWithClient(client, indexName, payload)
		var body []byte
		var readErr error
		if err == nil {
			body, readErr = io.ReadAll(res.Body)
			res.Body.Close()
		}
		opts.inflight.release(reserved)

		if err != nil {
			// Log the cause BEFORE running the on-error action: several threads can fail at the
			// same time and the first one to exit the process must not hide the original error.
			log.Printf("→ ES →→ Failure indexing Batch %d: %s", batch, err)
			common.ElasticSearchExecuteOnErrorAction(elasticsearchUrl, indexName, onErrorAction, "")
			log.Fatalf("Failure indexing Batch %d: %s", batch, err)
		}
		if readErr != nil {
			log.Printf("→ ES →→ Batch %d: cannot read the response body (status %d): %s", batch, res.StatusCode, readErr)
			common.ElasticSearchExecuteOnErrorAction(elasticsearchUrl, indexName, onErrorAction, "")
			log.Fatalf("Failure to read response body: %s", readErr)
		}

		if res.IsError() {
			if res.StatusCode == http.StatusTooManyRequests && attempt < opts.maxRetries {
				wait := retryDelay(attempt, opts.retryBase, opts.retryMax)
				log.Printf("→ ES →→ Batch %d: whole request rejected (429), retry %d/%d in %s",
					batch, attempt+1, opts.maxRetries, wait.Truncate(time.Millisecond))
				atomic.AddInt64(&totalItemsRetried, int64(len(ends)))
				time.Sleep(wait)
				continue
			}
			numErrors += len(ends)
			log.Printf("→ ES →→ Batch %d: response error, status %d: %s", batch, res.StatusCode, truncate(body, 2000))
			common.ElasticSearchExecuteOnErrorAction(elasticsearchUrl, indexName, onErrorAction, "")
			var raw map[string]interface{}
			if err := json.Unmarshal(body, &raw); err != nil {
				log.Fatalf("Failure to to parse response body: %s", err)
			}
			errInfo, _ := raw["error"].(map[string]interface{})
			log.Fatalf("  Error: [%d] %v: %v", res.StatusCode, errInfo["type"], errInfo["reason"])
		}

		var blk *types.ElasticSearchBulkResponse
		if err := json.Unmarshal(body, &blk); err != nil {
			log.Printf("→ ES →→ Batch %d: cannot parse the bulk response: %s: %s", batch, err, truncate(body, 2000))
			common.ElasticSearchExecuteOnErrorAction(elasticsearchUrl, indexName, onErrorAction, "")
			log.Fatalf("Failure to to parse response body: %s", err)
		}

		var rejected []int
		for i, d := range blk.Items {
			if d.Index.Status == http.StatusTooManyRequests {
				rejected = append(rejected, i)
				continue
			}
			if d.Index.Status > 201 {
				numErrors++
				log.Printf("→ ES →→ Batch %d: document rejected: [%d]: %s: %s: %s: %s",
					batch,
					d.Index.Status,
					d.Index.Error.Type,
					d.Index.Error.Reason,
					d.Index.Error.Cause.Type,
					d.Index.Error.Cause.Reason,
				)
				common.ElasticSearchExecuteOnErrorAction(elasticsearchUrl, indexName, onErrorAction, "")
				log.Fatalf("  Error: [%d]: %s: %s", d.Index.Status, d.Index.Error.Type, d.Index.Error.Reason)
			}
			numIndexed++
		}
		if len(rejected) == 0 {
			break
		}

		// Some documents were rejected because of the indexing pressure: send only those again.
		if len(blk.Items) != len(ends) {
			log.Printf("→ ES →→ Batch %d: the response has %d items but %d were sent", batch, len(blk.Items), len(ends))
			common.ElasticSearchExecuteOnErrorAction(elasticsearchUrl, indexName, onErrorAction, "")
			log.Fatalf("Cannot retry the rejected documents of Batch %d", batch)
		}
		if attempt >= opts.maxRetries {
			numErrors += len(rejected)
			first := blk.Items[rejected[0]].Index
			log.Printf("→ ES →→ Batch %d: %d documents still rejected after %d retries: [%d]: %s: %s",
				batch, len(rejected), opts.maxRetries, first.Status, first.Error.Type, first.Error.Reason)
			common.ElasticSearchExecuteOnErrorAction(elasticsearchUrl, indexName, onErrorAction, "")
			log.Fatalf("  Error: [%d]: %s: %s", first.Status, first.Error.Type, first.Error.Reason)
		}
		wait := retryDelay(attempt, opts.retryBase, opts.retryMax)
		log.Printf("→ ES →→ Batch %d: %d/%d documents rejected (429), retry %d/%d in %s",
			batch, len(rejected), len(ends), attempt+1, opts.maxRetries, wait.Truncate(time.Millisecond))
		atomic.AddInt64(&totalItemsRetried, int64(len(rejected)))
		payload, ends = selectDocs(payload, ends, rejected)
		time.Sleep(wait)
	}

	atomic.AddInt64(&totalItemsIndexed, int64(numIndexed))
	return numErrors, numIndexed
}

// selectDocs builds the payload with only the documents at the given positions and the matching
// end offsets.
func selectDocs(payload []byte, ends []int, selected []int) ([]byte, []int) {
	out := make([]byte, 0, len(payload)/2)
	newEnds := make([]int, 0, len(selected))
	for _, i := range selected {
		start := 0
		if i > 0 {
			start = ends[i-1]
		}
		out = append(out, payload[start:ends[i]]...)
		newEnds = append(newEnds, len(out))
	}
	return out, newEnds
}

func preparePayload(buf *bytes.Buffer, document map[string]bigquery.Value) {
	var meta []byte
	if _, found := document["id"]; found {
		meta = []byte(fmt.Sprintf(`{ "index" : { "_id": "%s" }}%s`, document["id"].(string), "\n"))
	} else {
		meta = []byte(fmt.Sprintf(`{ "index" : { }}%s`, "\n"))
	}

	body, err := json.Marshal(document)
	if err != nil {
		log.Fatalf("→ ES →→ Error parsing to json: %v", err)
	}
	body = append(body, "\n"...)
	buf.Grow(len(meta) + len(body))
	buf.Write(meta)
	buf.Write(body)
}

// Reports functions
func createPreReport(Batch int, start time.Time) {
	log.Printf(
		"→ ES →→ \x1b[1mBulk\x1b[0m: Batch size [%s]",
		humanize.Comma(int64(Batch)))
	log.Printf("→ ES →→  Start time: %v\n", start)
	log.Print("→ ES →→  Sending Batch ")
	log.Println(strings.Repeat("▁", 65))
}

func createReport(start time.Time, numErrors int, numIndexed int) {
	log.Print("\n")
	log.Println(strings.Repeat("▔", 65))

	duration := time.Since(start)

	if numErrors > 0 {
		log.Fatalf(
			"→ ES →→ Indexed [%s] documents with [%s] errors in %s (%s docs/sec)",
			humanize.Comma(int64(numIndexed)),
			humanize.Comma(int64(numErrors)),
			duration.Truncate(time.Millisecond),
			humanize.Comma(int64(1000.0/float64(duration/time.Millisecond)*float64(numIndexed))),
		)
		return
	}
	log.Printf(
		"→ ES →→ Sucessfuly indexed [%s] documents in %s (%s docs/sec)",
		humanize.Comma(int64(numIndexed)),
		duration.Truncate(time.Millisecond),
		humanize.Comma(int64(1000.0/float64(duration/time.Millisecond)*float64(numIndexed))),
	)
}

// truncate returns at most max bytes of b as a string, to keep error logs readable.
func truncate(b []byte, max int) string {
	if len(b) <= max {
		return string(b)
	}
	return string(b[:max]) + "...(truncated)"
}
