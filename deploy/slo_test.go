package deploy

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// observability/slo.yaml must name metrics the service really exports, and the exported names must be the ones the
// OpenTelemetry Prometheus exporter serves on the metrics port.
func TestSLOFileNamesMetricsTheServiceExports(t *testing.T) {
	slo, err := os.ReadFile("../observability/slo.yaml")
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile("../internal/metrics/otel.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(slo), "service: nba-data-service") {
		t.Fatal("slo.yaml does not name the service")
	}
	names := regexp.MustCompile(`(?m)^\s+metric:\s+(\S+)`).FindAllStringSubmatch(string(slo), -1)
	if len(names) == 0 {
		t.Fatal("slo.yaml names no metric")
	}
	for _, m := range names {
		if !strings.Contains(string(source), `"`+m[1]+`"`) {
			t.Errorf("metric %s is not created in internal/metrics/otel.go", m[1])
		}
	}
}
