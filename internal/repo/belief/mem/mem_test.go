package mem_test

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/belief/assertiontest"
	beliefmem "github.com/dbblackdiamond/pensieve/internal/repo/belief/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
)

func TestMemAssertionStore(t *testing.T) {
	assertiontest.RunSuite(t, func(t *testing.T) assertiontest.Backend {
		m := metamem.New()
		s := beliefmem.New(m)
		return assertiontest.Backend{
			Store: s, Meta: m,
			AssertionCount: s.AssertionCount,
			RevisionCount:  s.RevisionCount,
		}
	})
}
