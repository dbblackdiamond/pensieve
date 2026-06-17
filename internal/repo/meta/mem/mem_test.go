package mem_test

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	"github.com/dbblackdiamond/pensieve/internal/repo/meta/metatest"
)

func TestMemMetaContract(t *testing.T) {
	metatest.RunSuite(t, func(*testing.T) meta.Store { return mem.New() })
}
