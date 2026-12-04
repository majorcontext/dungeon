package egressmem_test

import (
	"testing"

	"github.com/majorcontext/dungeon/kube/egressmem"
	"github.com/majorcontext/dungeon/kube/egresstest"
)

func TestConformance(t *testing.T) {
	egresstest.Run(t, func(*testing.T) egresstest.Subject { return egresstest.Subject{Provider: egressmem.New()} })
}
