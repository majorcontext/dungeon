package egressmem_test

import (
	"testing"

	"go.majorcontext.com/dungeon/kube/egressmem"
	"go.majorcontext.com/dungeon/kube/egresstest"
)

func TestConformance(t *testing.T) {
	egresstest.Run(t, func(*testing.T) egresstest.Subject { return egresstest.Subject{Provider: egressmem.New()} })
}
