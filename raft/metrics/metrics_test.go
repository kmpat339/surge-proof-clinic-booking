package metrics

import (
	"bufio"
	"bytes"
	"regexp"
	"strings"
	"testing"
)

func render(r *Registry) string {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	r.WriteTo(w)
	w.Flush()
	return buf.String()
}

// sampleLine is one valid Prometheus text-format sample.
var sampleLine = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*(\{([a-zA-Z_][a-zA-Z0-9_]*="([^"\\]|\\.)*",?)*\})? [-+0-9.eEInfa]+$`)

// ValidateText checks every line is a comment or a well-formed sample.
func validateText(t *testing.T, text string) {
	t.Helper()
	for _, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if strings.HasPrefix(line, "# HELP ") || strings.HasPrefix(line, "# TYPE ") {
			continue
		}
		if !sampleLine.MatchString(line) {
			t.Fatalf("invalid exposition line: %q", line)
		}
	}
}

func TestExpositionFormat(t *testing.T) {
	r := NewRegistry()
	reqs := NewCounterVec("http_requests_total", "Requests.", "endpoint", "status")
	reqs.With("POST /v1/hold", "201").Add(3)
	reqs.With("POST /v1/hold", "409").Inc()
	reqs.With(`weird "label"`, "500").Inc()
	lat, h := NewHistogram("op_seconds", "Latency.", []float64{0.001, 0.01, 0.1})
	for _, v := range []float64{0.0005, 0.002, 0.002, 0.05, 3} {
		h.Observe(v)
	}
	r.Register(reqs, lat, GaugeFunc("raft_term", "Term.", func() float64 { return 7 }),
		GaugeVecFunc("raft_follower_lag_entries", "Lag.", "peer", func() map[string]float64 {
			return map[string]float64{"n2": 0, "n3": 12}
		}))
	out := render(r)
	validateText(t, out)

	for _, want := range []string{
		`http_requests_total{endpoint="POST /v1/hold",status="201"} 3`,
		`http_requests_total{endpoint="weird \"label\"",status="500"} 1`,
		// Buckets are cumulative.
		`op_seconds_bucket{le="0.001"} 1`,
		`op_seconds_bucket{le="0.01"} 3`,
		`op_seconds_bucket{le="0.1"} 4`,
		`op_seconds_bucket{le="+Inf"} 5`,
		`op_seconds_count 5`,
		`raft_term 7`,
		`raft_follower_lag_entries{peer="n3"} 12`,
		"# TYPE op_seconds histogram",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
	if h.Sum() < 3.05 || h.Sum() > 3.06 {
		t.Fatalf("sum = %v", h.Sum())
	}
}

func BenchmarkHistogramObserve(b *testing.B) {
	_, h := NewHistogram("x", "x", LatencyBuckets)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.Observe(0.003)
		}
	})
}
