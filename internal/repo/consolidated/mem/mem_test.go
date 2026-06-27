package mem_test

import (
	"testing"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/repo/consolidated/consolidatedtest"
	"github.com/dbblackdiamond/pensieve/internal/repo/consolidated/mem"
)

func TestMemConsolidatedContract(t *testing.T) {
	consolidatedtest.RunSuite(t, func(t *testing.T) consolidatedtest.Backend {
		s := mem.New()
		return consolidatedtest.Backend{
			Store:       s,
			Count:       s.Count,
			ActiveCount: func(ep uuid.UUID) int { return s.ActiveCountForEpisode(ep) },
			All:         func() []consolidated.ConsolidatedMemory { return s.All() },
		}
	})
}
