package mem_test

import (
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/repo/episode/episodetest"
	"github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
)

func TestMemEpisodeStore(t *testing.T) {
	episodetest.RunSuite(t, func(t *testing.T) episode.Store { return mem.New() })
}
