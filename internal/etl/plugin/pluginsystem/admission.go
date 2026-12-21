package pluginsystem

import "context"

type deterministicAdmissionKey struct{}

func deterministicContext(ctx context.Context, required bool) context.Context {
	if required {
		return context.WithValue(ctx, deterministicAdmissionKey{}, true)
	}
	return ctx
}

func deterministicRequired(ctx context.Context) bool {
	required, _ := ctx.Value(deterministicAdmissionKey{}).(bool)
	return required
}
