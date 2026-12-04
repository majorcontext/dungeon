package kube

import (
	"context"
	"iter"

	"github.com/majorcontext/dungeon/sandbox"
)

func (d *Driver) DeleteBootSecret(ctx context.Context, b sandbox.Key, f sandbox.Fence) error {
	return d.Client.DeleteBootSecret(ctx, string(b), f)
}

func (d *Driver) listBootSecrets(ctx context.Context) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		secrets, err := d.Client.ListBootSecrets(ctx)
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, s := range secrets {
			if !yield(sandbox.Object{Kind: sandbox.KindBootSecret, Box: sandbox.Key(s.BoxID), Fence: sandbox.Fence{Epoch: s.Epoch, Token: s.Token}}, nil) {
				return
			}
		}
	}
}
