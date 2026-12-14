package common

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)

// ElasticSearchCreateLoadClient creates ONE client meant to be shared by all the bulk workers.
// The default transport only keeps 2 idle connections per host, so with many workers the
// connections were continuously closed and reopened. Here the pool is sized to the workers.
func ElasticSearchCreateLoadClient(url string, workers int) *elasticsearch.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = workers * 2
	transport.MaxIdleConnsPerHost = workers * 2
	transport.MaxConnsPerHost = 0
	transport.IdleConnTimeout = 90 * time.Second

	client, err := elasticsearch.NewClient(elasticsearch.Config{
		Addresses: []string{url},
		Transport: transport,
	})
	if err != nil {
		log.Fatalf("→ ES →→ Error creating the client: %s", err)
	}
	return client
}

// ElasticSearchExecuteBulkWithClient is like ElasticSearchExecuteBulk but it reuses the
// given client and does not refresh the index after every bulk request.
func ElasticSearchExecuteBulkWithClient(
	client *elasticsearch.Client,
	indexName string,
	body []byte,
) (*esapi.Response, error) {
	return client.Bulk(
		bytes.NewReader(body),
		client.Bulk.WithIndex(indexName),
		client.Bulk.WithRefresh("false"),
	)
}

// ElasticSearchCountDocs returns the number of documents of the index.
func ElasticSearchCountDocs(client *elasticsearch.Client, indexName string) (int64, error) {
	res, err := client.Count(client.Count.WithIndex(indexName))
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.IsError() {
		return 0, fmt.Errorf("count failed: %s", res.String())
	}
	var out struct {
		Count int64 `json:"count"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return 0, err
	}
	return out.Count, nil
}

// LoadSettings holds the index settings that are relaxed during a bulk load.
// A nil value means "not explicitly set" (the cluster default applies).
type LoadSettings struct {
	RefreshInterval *string
	NumReplicas     *string
}

// ElasticSearchGetLoadSettings reads the current explicit values of the settings.
func ElasticSearchGetLoadSettings(client *elasticsearch.Client, indexName string) (LoadSettings, error) {
	res, err := client.Indices.GetSettings(
		client.Indices.GetSettings.WithIndex(indexName),
		client.Indices.GetSettings.WithFlatSettings(true),
	)
	if err != nil {
		return LoadSettings{}, err
	}
	defer res.Body.Close()
	if res.IsError() {
		return LoadSettings{}, fmt.Errorf("get settings failed: %s", res.String())
	}
	var out map[string]struct {
		Settings map[string]interface{} `json:"settings"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return LoadSettings{}, err
	}
	var s LoadSettings
	for _, idx := range out {
		if v, ok := idx.Settings["index.refresh_interval"].(string); ok {
			s.RefreshInterval = &v
		}
		if v, ok := idx.Settings["index.number_of_replicas"].(string); ok {
			s.NumReplicas = &v
		}
	}
	return s, nil
}

// ElasticSearchPutLoadSettings applies refresh_interval / number_of_replicas. Passing nil resets
// the setting to the cluster default (JSON null).
func ElasticSearchPutLoadSettings(
	client *elasticsearch.Client,
	indexName string,
	refreshInterval *string,
	numReplicas *string,
) error {
	body, err := json.Marshal(map[string]interface{}{
		"index": map[string]interface{}{
			"refresh_interval":   refreshInterval,
			"number_of_replicas": numReplicas,
		},
	})
	if err != nil {
		return err
	}
	res, err := client.Indices.PutSettings(
		strings.NewReader(string(body)),
		client.Indices.PutSettings.WithIndex(indexName),
	)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("put settings failed: %s", res.String())
	}
	return nil
}

// ElasticSearchRefresh makes the indexed documents searchable.
func ElasticSearchRefresh(client *elasticsearch.Client, indexName string) error {
	res, err := client.Indices.Refresh(client.Indices.Refresh.WithIndex(indexName))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("refresh failed: %s", res.String())
	}
	return nil
}
