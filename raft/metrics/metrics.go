// Package metrics is a small, dependency-free Prometheus instrumentation
// library: counters, gauges and histograms, exposed in the Prometheus text
// format (version 0.0.4) that Prometheus scrapes from /metrics.
//
// All hot-path operations (Inc, Add, Observe) are lock-free atomics, so
// instrumenting the Raft event loop and the request path costs nanoseconds.
package metrics

import (
	"bufio"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// LatencyBuckets are histogram bounds in seconds, from 100µs (an in-memory
// fast-path answer) to 5s (a slow failover).
var LatencyBuckets = []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

// SizeBuckets are histogram bounds for counts (e.g. commands per log entry).
var SizeBuckets = []float64{1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000}

// Collector is anything that can write itself in the text format.
type Collector interface {
	write(w *bufio.Writer)
}

// Registry holds collectors and serves them.
type Registry struct {
	mu sync.Mutex
	cs []Collector
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{} }

// Register adds collectors.
func (r *Registry) Register(cs ...Collector) {
	r.mu.Lock()
	r.cs = append(r.cs, cs...)
	r.mu.Unlock()
}

// Handler serves the registry at /metrics.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		bw := bufio.NewWriter(w)
		r.WriteTo(bw)
		bw.Flush()
	})
}

// WriteTo writes every collector in the text format.
func (r *Registry) WriteTo(w *bufio.Writer) {
	r.mu.Lock()
	cs := append([]Collector(nil), r.cs...)
	r.mu.Unlock()
	for _, c := range cs {
		c.write(w)
	}
}

func header(w *bufio.Writer, name, help, typ string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, escapeHelp(help), name, typ)
}

// ---------------------------------------------------------------- counter

// Counter is a monotonically increasing integer.
type Counter struct{ v atomic.Uint64 }

func (c *Counter) Inc()         { c.v.Add(1) }
func (c *Counter) Add(n uint64) { c.v.Add(n) }
func (c *Counter) Value() uint64 {
	return c.v.Load()
}

// CounterVec is a family of counters with labels.
type CounterVec struct {
	name, help string
	labels     []string
	mu         sync.RWMutex
	children   map[string]*Counter
}

// NewCounterVec creates a counter family.
func NewCounterVec(name, help string, labels ...string) *CounterVec {
	return &CounterVec{name: name, help: help, labels: labels, children: map[string]*Counter{}}
}

// With returns the counter for these label values (in label order).
func (v *CounterVec) With(values ...string) *Counter {
	k := joinKey(values)
	v.mu.RLock()
	c := v.children[k]
	v.mu.RUnlock()
	if c != nil {
		return c
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if c = v.children[k]; c == nil {
		c = &Counter{}
		v.children[k] = c
	}
	return c
}

func (v *CounterVec) write(w *bufio.Writer) {
	header(w, v.name, v.help, "counter")
	v.mu.RLock()
	defer v.mu.RUnlock()
	for _, k := range sortedKeys(v.children) {
		fmt.Fprintf(w, "%s%s %d\n", v.name, labelString(v.labels, splitKey(k), "", ""), v.children[k].Value())
	}
}

// ---------------------------------------------------------------- func-backed metrics

// Func is a counter or gauge whose value is read at scrape time (e.g. the
// current Raft term), optionally one series per label value.
type Func struct {
	name, help, typ, label string
	f                      func() map[string]float64
}

// GaugeFunc exposes f() as a gauge.
func GaugeFunc(name, help string, f func() float64) *Func {
	return &Func{name: name, help: help, typ: "gauge", f: func() map[string]float64 { return map[string]float64{"": f()} }}
}

// CounterFunc exposes f() as a counter (f must never decrease).
func CounterFunc(name, help string, f func() float64) *Func {
	return &Func{name: name, help: help, typ: "counter", f: func() map[string]float64 { return map[string]float64{"": f()} }}
}

// GaugeVecFunc exposes one gauge per key of f(), labelled label=key.
func GaugeVecFunc(name, help, label string, f func() map[string]float64) *Func {
	return &Func{name: name, help: help, typ: "gauge", label: label, f: f}
}

// CounterVecFunc exposes one counter per key of f(), labelled label=key.
func CounterVecFunc(name, help, label string, f func() map[string]float64) *Func {
	return &Func{name: name, help: help, typ: "counter", label: label, f: f}
}

func (g *Func) write(w *bufio.Writer) {
	header(w, g.name, g.help, g.typ)
	vals := g.f()
	for _, k := range sortedKeys(vals) {
		ls := ""
		if g.label != "" {
			ls = labelString([]string{g.label}, []string{k}, "", "")
		}
		fmt.Fprintf(w, "%s%s %s\n", g.name, ls, formatFloat(vals[k]))
	}
}

// ---------------------------------------------------------------- histogram

// Histogram counts observations into cumulative buckets (Prometheus style),
// so latency percentiles can be computed with histogram_quantile().
type Histogram struct {
	bounds []float64
	counts []atomic.Uint64 // per bucket (not cumulative); last is +Inf
	sum    atomic.Uint64   // float64 bits
	count  atomic.Uint64
}

func newHistogram(bounds []float64) *Histogram {
	return &Histogram{bounds: bounds, counts: make([]atomic.Uint64, len(bounds)+1)}
}

// Observe records one value.
func (h *Histogram) Observe(v float64) {
	i := sort.SearchFloat64s(h.bounds, v) // first bound >= v
	h.counts[i].Add(1)
	h.count.Add(1)
	for {
		old := h.sum.Load()
		if h.sum.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

// ObserveDuration records a duration in seconds.
func (h *Histogram) ObserveDuration(d time.Duration) { h.Observe(d.Seconds()) }

// Count returns how many values were observed.
func (h *Histogram) Count() uint64 { return h.count.Load() }

// Sum returns the sum of observed values.
func (h *Histogram) Sum() float64 { return math.Float64frombits(h.sum.Load()) }

func (h *Histogram) writeSeries(w *bufio.Writer, name string, labels, values []string) {
	var cum uint64
	for i, b := range h.bounds {
		cum += h.counts[i].Load()
		fmt.Fprintf(w, "%s_bucket%s %d\n", name, labelString(labels, values, "le", formatFloat(b)), cum)
	}
	cum += h.counts[len(h.bounds)].Load()
	fmt.Fprintf(w, "%s_bucket%s %d\n", name, labelString(labels, values, "le", "+Inf"), cum)
	fmt.Fprintf(w, "%s_sum%s %s\n", name, labelString(labels, values, "", ""), formatFloat(h.Sum()))
	fmt.Fprintf(w, "%s_count%s %d\n", name, labelString(labels, values, "", ""), cum)
}

// HistogramVec is a family of histograms with labels (no labels is fine).
type HistogramVec struct {
	name, help string
	labels     []string
	bounds     []float64
	mu         sync.RWMutex
	children   map[string]*Histogram
}

// NewHistogramVec creates a histogram family.
func NewHistogramVec(name, help string, bounds []float64, labels ...string) *HistogramVec {
	return &HistogramVec{name: name, help: help, labels: labels, bounds: bounds, children: map[string]*Histogram{}}
}

// NewHistogram creates a histogram family with no labels and returns it and
// its only member.
func NewHistogram(name, help string, bounds []float64) (*HistogramVec, *Histogram) {
	v := NewHistogramVec(name, help, bounds)
	return v, v.With()
}

// With returns the histogram for these label values.
func (v *HistogramVec) With(values ...string) *Histogram {
	k := joinKey(values)
	v.mu.RLock()
	h := v.children[k]
	v.mu.RUnlock()
	if h != nil {
		return h
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if h = v.children[k]; h == nil {
		h = newHistogram(v.bounds)
		v.children[k] = h
	}
	return h
}

func (v *HistogramVec) write(w *bufio.Writer) {
	header(w, v.name, v.help, "histogram")
	v.mu.RLock()
	defer v.mu.RUnlock()
	for _, k := range sortedKeys(v.children) {
		v.children[k].writeSeries(w, v.name, v.labels, splitKey(k))
	}
}

// ---------------------------------------------------------------- text-format helpers

const keySep = "\xff"

func joinKey(values []string) string { return strings.Join(values, keySep) }

func splitKey(k string) []string {
	if k == "" {
		return nil
	}
	return strings.Split(k, keySep)
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// labelString renders {a="x",b="y"} plus an optional extra pair (le for buckets).
func labelString(names, values []string, extraName, extraValue string) string {
	if len(names) == 0 && extraName == "" {
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	n := 0
	for i, name := range names {
		v := ""
		if i < len(values) {
			v = values[i]
		}
		if n > 0 {
			b.WriteByte(',')
		}
		b.WriteString(name)
		b.WriteString(`="`)
		b.WriteString(escapeLabel(v))
		b.WriteByte('"')
		n++
	}
	if extraName != "" {
		if n > 0 {
			b.WriteByte(',')
		}
		b.WriteString(extraName)
		b.WriteString(`="`)
		b.WriteString(extraValue)
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func escapeLabel(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func escapeHelp(s string) string {
	return strings.NewReplacer(`\`, `\\`, "\n", `\n`).Replace(s)
}

func formatFloat(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	case math.IsNaN(f):
		return "NaN"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}
