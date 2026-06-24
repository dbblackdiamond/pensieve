package mem

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/enrichment/enrichtest"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
)

func TestMemEnrichmentStore_Contract(t *testing.T) {
	enrichtest.RunSuite(t, func(t *testing.T) enrichtest.Backend {
		m := metamem.New()
		s := New(m)
		return enrichtest.Backend{Store: s, Meta: m, Inspect: s}
	})
}
