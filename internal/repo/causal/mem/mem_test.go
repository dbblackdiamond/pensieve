package mem_test

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/causal/causaltest"
	causalmem "github.com/dbblackdiamond/pensieve/internal/repo/causal/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
)

func TestMemCausalStore(t *testing.T) {
	causaltest.RunSuite(t, func(t *testing.T) causaltest.Backend {
		m := metamem.New()
		s := causalmem.New(m)
		return causaltest.Backend{Store: s, Meta: m, LinkCount: s.LinkCount}
	})
}
