package common

import (
	"context"
	"log"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/iterator"
)

// schemaMapper converts the []bigquery.Value rows returned by the BigQuery iterator into
// map[string]bigquery.Value documents. It produces exactly the same output as toMapJson,
// but computes the column names (and the mappers of nested records) only once per schema
// instead of once per row (and once per nested element).
type schemaMapper struct {
	names    []string
	isRecord []bool
	nested   []*schemaMapper
}

func newSchemaMapper(schema bigquery.Schema) *schemaMapper {
	m := &schemaMapper{
		names:    BigQueryGetColumnNamesFromTableSchema(schema),
		isRecord: make([]bool, len(schema)),
		nested:   make([]*schemaMapper, len(schema)),
	}
	for i := range schema {
		if schema[i].Type == "RECORD" {
			m.isRecord[i] = true
			m.nested[i] = newSchemaMapper(schema[i].Schema)
		}
	}
	return m
}

func (m *schemaMapper) toMap(values []bigquery.Value) map[string]bigquery.Value {
	var dataMapped = make(map[string]bigquery.Value, len(m.names))
	for i := 0; i < len(m.names); i++ {
		if !m.isRecord[i] {
			dataMapped[m.names[i]] = values[i]
			continue
		}
		if values[i] == nil {
			dataMapped[m.names[i]] = values[i]
			continue
		}
		valuesNested := values[i].([]bigquery.Value)
		var valuesParsed = make([]map[string]bigquery.Value, len(valuesNested))
		var aux = make(map[string]bigquery.Value)
		for c := 0; c < len(valuesNested); c++ {
			if reflect.TypeOf(valuesNested[c]).Kind() != reflect.Interface &&
				reflect.TypeOf(valuesNested[c]).Kind() != reflect.Slice {
				aux[m.nested[i].names[c]] = valuesNested[c]
				dataMapped[m.names[i]] = aux
			} else {
				valuesParsed[c] = m.nested[i].toMap(valuesNested[c].([]bigquery.Value))
				dataMapped[m.names[i]] = valuesParsed
			}
		}
	}
	return dataMapped
}

// BigQueryParseResultsToJsonCached is the sequential reader (same behaviour as
// BigQueryParseResultsToJson) using the cached schema mapper.
func BigQueryParseResultsToJsonCached(it *bigquery.RowIterator, ch chan map[string]bigquery.Value) {
	log.Println("→ BQ →→ Parsing results to JSON (sequential)")

	var mapper *schemaMapper
	for {
		var values []bigquery.Value
		err := it.Next(&values)

		if err == iterator.Done {
			close(ch)
			break
		}
		if err != nil {
			log.Fatalf("→ BQ →→ Error: %v", err)
		}
		if mapper == nil {
			// The schema is only guaranteed to be populated after the first call to Next.
			mapper = newSchemaMapper(it.Schema)
		}
		ch <- mapper.toMap(values)
	}
}

// BigQueryRunQuery runs the query and waits until it is done, returning the job so the results
// can be read (possibly in parallel) afterwards.
func BigQueryRunQuery(
	ctx context.Context,
	projectId string,
	sqlQuery string,
	labels map[string]string,
) *bigquery.Job {
	log.Println("→ BQ →→ Making query to get data from bigQuery")
	client := BigQueryCreateClient(ctx, projectId)

	query := client.Query(sqlQuery)
	query.AllowLargeResults = true
	if labels != nil {
		query.QueryConfig.Labels = labels
	}

	job, err := query.Run(ctx)
	if err != nil {
		log.Fatalf("→ BQ →→ Error running query: %v", err)
	}
	status, err := job.Wait(ctx)
	if err != nil {
		log.Fatalf("→ BQ →→ Error waiting for the query: %v", err)
	}
	if err := status.Err(); err != nil {
		log.Fatalf("→ BQ →→ Query failed: %v", err)
	}
	return job
}

type rowRange struct {
	start uint64
	count uint64
}

// splitRowRanges splits [0, total) in consecutive ranges of at most chunkRows rows.
func splitRowRanges(total uint64, chunkRows uint64) []rowRange {
	if chunkRows == 0 {
		chunkRows = total
	}
	ranges := make([]rowRange, 0, total/chunkRows+1)
	for start := uint64(0); start < total; start += chunkRows {
		count := chunkRows
		if start+count > total {
			count = total - start
		}
		ranges = append(ranges, rowRange{start: start, count: count})
	}
	return ranges
}

// BigQueryParseResultsToJsonParallel reads the results of a finished query job using `workers`
// concurrent readers. Each reader takes a range of rows (using the StartIndex of the results
// API) and sends the parsed documents to ch. ch is closed when all the rows were sent.
// The order of the documents is not guaranteed.
func BigQueryParseResultsToJsonParallel(
	ctx context.Context,
	job *bigquery.Job,
	workers int,
	chunkRows uint64,
	ch chan map[string]bigquery.Value,
) {
	// Job.Read returns the schema and the total number of rows without fetching any row.
	it0, err := job.Read(ctx)
	if err != nil {
		log.Fatalf("→ BQ →→ Error reading the query results: %v", err)
	}
	total := it0.TotalRows
	mapper := newSchemaMapper(it0.Schema)
	ranges := splitRowRanges(total, chunkRows)
	log.Printf(
		"→ BQ →→ Parsing results to JSON: %d rows, %d workers, %d ranges of up to %d rows",
		total, workers, len(ranges), chunkRows,
	)

	rangesCh := make(chan rowRange, len(ranges))
	for _, r := range ranges {
		rangesCh <- r
	}
	close(rangesCh)

	var wg sync.WaitGroup
	var rowsRead uint64
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := range rangesCh {
				readRange(ctx, job, mapper, r, ch)
				n := atomic.AddUint64(&rowsRead, r.count)
				log.Printf("→ BQ →→ Read %d/%d rows (%s elapsed)", n, total, time.Since(start).Truncate(time.Second))
			}
		}()
	}
	go func() {
		wg.Wait()
		close(ch)
	}()
}

func readRange(
	ctx context.Context,
	job *bigquery.Job,
	mapper *schemaMapper,
	r rowRange,
	ch chan map[string]bigquery.Value,
) {
	it, err := job.Read(ctx)
	if err != nil {
		log.Fatalf("→ BQ →→ Error reading the query results: %v", err)
	}
	it.StartIndex = r.start
	pageSize := r.count
	if pageSize > 10000 {
		pageSize = 10000
	}
	it.PageInfo().MaxSize = int(pageSize)

	var read uint64
	for read < r.count {
		var values []bigquery.Value
		err := it.Next(&values)
		if err == iterator.Done {
			log.Fatalf("→ BQ →→ Unexpected end of results: read %d of %d rows from index %d", read, r.count, r.start)
		}
		if err != nil {
			log.Fatalf("→ BQ →→ Error: %v", err)
		}
		ch <- mapper.toMap(values)
		read++
	}
}
