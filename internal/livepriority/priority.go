// Package livepriority carries capture priority and late demand across Live
// transport and local Holder lookups without extending the public source API.
package livepriority

import "context"

type backgroundKey struct{}

// Background marks a capture. A non-nil channel promotes this particular
// lookup when closed. The ordinary sequential localizer never closes one.
func Background(ctx context.Context, demand <-chan struct{}) context.Context {
	return context.WithValue(ctx, backgroundKey{}, demand)
}

func Demand(ctx context.Context) <-chan struct{} {
	ch, _ := ctx.Value(backgroundKey{}).(<-chan struct{})
	return ch
}

func IsBackground(ctx context.Context) bool {
	ch, ok := ctx.Value(backgroundKey{}).(<-chan struct{})
	select {
	case <-ch:
		return false
	default:
		return ok
	}
}
