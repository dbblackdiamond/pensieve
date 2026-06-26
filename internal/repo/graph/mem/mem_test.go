package mem_test

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/repo/graph/graphtest"
	graphmem "github.com/dbblackdiamond/pensieve/internal/repo/graph/mem"
)

func TestMemGraphStore(t *testing.T) {
	graphtest.RunSuite(t, func(t *testing.T) graph.Store {
		return graphmem.New()
	})
}
