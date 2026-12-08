// Package writebudget attaches optional admission to the ordinary encoding pass.
package writebudget

import (
	"context"
	"io"
)

type key struct{}
type Reserve func(int) (finish func(int), err error)

func WithReservation(ctx context.Context, reserve Reserve) context.Context {
	return context.WithValue(ctx, key{}, reserve)
}

// Writer leaves ordinary capture unchanged when no budget is attached. Finish
// receives the bytes actually written, including partial writes on failure.
func Writer(ctx context.Context, dst io.Writer) io.Writer {
	reserve, _ := ctx.Value(key{}).(Reserve)
	if reserve == nil {
		return dst
	}
	return writer{dst, reserve}
}

type writer struct {
	dst     io.Writer
	reserve Reserve
}

func (w writer) Write(b []byte) (int, error) {
	finish, err := w.reserve(len(b))
	if err != nil {
		return 0, err
	}
	n, err := w.dst.Write(b)
	finish(n)
	return n, err
}
