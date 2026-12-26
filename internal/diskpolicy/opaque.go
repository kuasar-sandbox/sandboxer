// Package diskpolicy scopes filesystem validation to the execution boundary.
// Only the trusted runtime selects this policy, never artifact metadata.
package diskpolicy

import "context"

type opaqueKey struct{}

// WithOpaque allows host-side access to carrier metadata and byte ranges
// only. The receiving Sentry must validate the filesystems before launch.
func WithOpaque(ctx context.Context) context.Context {
	return context.WithValue(ctx, opaqueKey{}, true)
}

// Opaque reports whether this request defers filesystem checks to Sentry.
func Opaque(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(opaqueKey{}).(bool)
	return v
}
