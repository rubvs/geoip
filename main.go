package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/elastic/apm-tools/pkg/espoll"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)

const (
	adminElasticsearchUser  = "admin"
	adminElasticsearchPass  = "changeme"
	maxElasticsearchBackoff = 10 * time.Second
)

var (
	Elasticsearch *espoll.Client
)

func main() {
	apmServerURL := "http://localhost:8300/intake/v2/rum/events"

	initElasticSearch()

	const body = `{"metadata":{"service":{"name":"rum-js-test","agent":{"name":"rum-js","version":"5.5.0"}}}}
{"transaction":{"trace_id":"611f4fa950f04631aaaaaaaaaaaaaaaa","id":"611f4fa950f04631","type":"page-load","duration":643,"span_count":{"started":0}}}
{"metricset":{"samples":{"transaction.breakdown.count":{"value":12},"transaction.duration.sum.us":{"value":12},"transaction.duration.count":{"value":2},"transaction.self_time.sum.us":{"value":10},"transaction.self_time.count":{"value":2},"span.self_time.count":{"value":1},"span.self_time.sum.us":{"value":633.288}},"transaction":{"type":"request","name":"GET /"},"span":{"type":"external","subtype":"http"},"timestamp": 1496170422281000}}
`
	serverURL, err := url.Parse(apmServerURL)
	if err != nil {
		fmt.Printf("Error parsing server URL: %v\n", err)
		return
	}

	req, err := http.NewRequest("POST", serverURL.String(), strings.NewReader(body))
	if err != nil {
		fmt.Printf("Error creating request: %v\n", err)
		return
	}

	req.Header.Set("Content-Type", "application/x-ndjson")
	ipAddress := "220.244.41.16"
	req.Header.Set("X-Forwarded-For", ipAddress)

	// Send the request
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Printf("Error sending request: %v\n", err)
		return
	}
	defer resp.Body.Close()

	fmt.Printf("Response status: %s\n", resp.Status)
	fmt.Println("resp:", resp)

	result := ExpectMinDocs(Elasticsearch, 2, "traces-apm*,metrics-apm*", espoll.TermsQuery{
		Field:  "processor.event",
		Values: []any{"transaction", "metric"},
	})

	for _, hit := range result.Hits.Hits {
		// The "tags" field should only be populated if enrichment failed.
		_, hasTags := hit.Source["tags"]
		if hasTags {
			log.Fatalln("did not expecte tags field to be present")
		}
		// The "client.geo" field should only be populated if enrichment succeeded.
		if hit.Source["client"] != nil {
			_, hasClientGeo := hit.Source["client"].(map[string]any)["geo"]
			if !hasClientGeo {
				log.Fatalln("expected client.geo field to be present when GeoIP database is mounted")
			}
		}
	}
}

func ExpectMinDocs(
	es *espoll.Client,
	min int,
	index string,
	query any,
	opts ...espoll.RequestOption,
) espoll.SearchResult {
	req := es.NewSearchRequest(index)

	req.ExpandWildcards = "open,hidden"
	if min > 10 {
		req = req.WithSize(min)
	}
	if query != nil {
		req = req.WithQuery(query)
	}

	var result espoll.SearchResult
	opts = append(opts, espoll.WithCondition(espoll.AllCondition(
		result.Hits.MinHitsCondition(min),
		result.Hits.TotalHitsCondition(req),
	)))

	refreshReq := esapi.IndicesRefreshRequest{
		Index:           strings.Split(",", index),
		ExpandWildcards: "all",
	}
	rsp, err := refreshReq.Do(context.Background(), es.Transport)
	if err != nil {
		panic(err)
	}

	rsp.Body.Close()

	if _, err := req.Do(context.Background(), &result, opts...); err != nil {
		panic(err)
	}
	return result
}

func initElasticSearch() {
	cfg := newElasticsearchConfig()
	cfg.Username = "elastic"
	cfg.Password = "<REDACTED>"
	client, err := elasticsearch.NewClient(cfg)
	if err != nil {
		panic(err)
	}
	Elasticsearch = &espoll.Client{Client: client}
}

func newElasticsearchConfig() elasticsearch.Config {
	return elasticsearch.Config{
		Addresses:  []string{"<REDACTED>:443"},
		MaxRetries: 5,
		RetryBackoff: func(attempt int) time.Duration {
			backoff := (500 * time.Millisecond) * (1 << (attempt - 1))
			if backoff > maxElasticsearchBackoff {
				backoff = maxElasticsearchBackoff
			}
			return backoff
		},
	}
}
