package computemem_test

import (
	"testing"

	"github.com/majorcontext/dungeon/kube/computemem"
	"github.com/majorcontext/dungeon/kube/computetest"
)

func TestConformance(t *testing.T) {
	computetest.Run(t, func(t *testing.T) computetest.Subject {
		c := computemem.New()
		return computetest.Subject{Client: c, SourceDisk: c.SeedDisk("r-a", "src", 10), Region: "r", Zones: []string{"r-a"}}
	})
}
