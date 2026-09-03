package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestUnmatchedRoutesShareOneMetricSeries(t *testing.T) {
	handler := metricsMiddleware(http.NotFoundHandler())
	const method = "RANDOM404"
	for index := 0; index < 200; index++ {
		request := httptest.NewRequest(method, fmt.Sprintf("/missing/%d/random", index), nil)
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}

	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var matchingSeries int
	for _, family := range families {
		if family.GetName() != "ojs_http_requests_total" {
			continue
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string, len(metric.Label))
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["method"] != method {
				continue
			}
			matchingSeries++
			if labels["path"] != "<unmatched>" || labels["status"] != "404" {
				t.Fatalf("unmatched metric labels = %v", labels)
			}
		}
	}
	if matchingSeries != 1 {
		t.Fatalf("unmatched route metric series = %d, want 1", matchingSeries)
	}
}
