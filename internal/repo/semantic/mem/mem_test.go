package mem_test

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/semantic/mem"
	"github.com/dbblackdiamond/pensieve/internal/repo/semantic/semantictest"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
)

func TestMemSemanticStore(t *testing.T) {
	semantictest.RunSuite(t, func(t *testing.T) semantic.Store { return mem.New() })
}
