// Package nop provides a no-op metrics.Provider for tests and the local run mode.
package nop

import "github.com/dbblackdiamond/pensieve/pkg/metrics"

// Provider is a metrics.Provider whose metrics discard all observations.
type Provider struct{}

// New returns a no-op metrics provider.
func New() *Provider { return &Provider{} }

func (Provider) Counter(string, ...string) metrics.Counter     { return counter{} }
func (Provider) Gauge(string, ...string) metrics.Gauge         { return gauge{} }
func (Provider) Histogram(string, ...string) metrics.Histogram { return histogram{} }

type counter struct{}

func (c counter) With(...string) metrics.Counter { return c }
func (counter) Add(float64)                      {}

type gauge struct{}

func (g gauge) With(...string) metrics.Gauge { return g }
func (gauge) Set(float64)                    {}
func (gauge) Add(float64)                    {}

type histogram struct{}

func (h histogram) With(...string) metrics.Histogram { return h }
func (histogram) Observe(float64)                    {}
