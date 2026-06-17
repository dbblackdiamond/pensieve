package mem_test

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timelinetest"
	"github.com/dbblackdiamond/pensieve/internal/timeline"
)

type harness struct{}

func (harness) New(*testing.T) timeline.Store { return mem.New() }

// Reopen returns the same instance: in-memory data lives in the store, so a
// "restart" still sees the same records (which is exactly what proves the dedup
// guard lives in the store, not a connection).
func (harness) Reopen(_ *testing.T, s timeline.Store) timeline.Store { return s }

func TestMemContract(t *testing.T) {
	timelinetest.RunSuite(t, harness{})
}
