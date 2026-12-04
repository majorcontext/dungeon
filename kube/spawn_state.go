package kube

import (
	"context"

	"github.com/majorcontext/dungeon/sandbox"
)

// SpawnState reports boxID's live spawn progress. It satisfies
// lifecycle.SpawnStateReader.
func (a *Lifecycle) SpawnState(ctx context.Context, boxID string) (sandbox.SpawnView, error) {
	st, err := a.Driver.Inspect(ctx, sandbox.Key(boxID))
	if err != nil {
		return sandbox.SpawnView{}, err
	}
	return sandbox.SpawnStateOf(st, true), nil
}
