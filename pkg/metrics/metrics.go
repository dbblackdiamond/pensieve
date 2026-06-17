// Package metrics defines the small observability interfaces used across
// Pensieve services. Concrete providers (nop, prometheus) live in subpackages so
// the core and adapters depend only on these interfaces, never on a metrics
// backend.
package metrics

// Counter is a monotonically increasing metric (e.g. records ingested).
type Counter interface {
	With(labelValues ...string) Counter
	Add(delta float64)
}

// Gauge is a metric that moves up and down (e.g. enrichment queue depth).
type Gauge interface {
	With(labelValues ...string) Gauge
	Set(value float64)
	Add(delta float64)
}

// Histogram summarizes repeated observations (e.g. append latency).
type Histogram interface {
	With(labelValues ...string) Histogram
	Observe(value float64)
}

// Provider constructs named metrics. labelKeys declares the label dimensions so
// providers can eagerly register a metric before its first observation.
type Provider interface {
	Counter(name string, labelKeys ...string) Counter
	Gauge(name string, labelKeys ...string) Gauge
	Histogram(name string, labelKeys ...string) Histogram
}
