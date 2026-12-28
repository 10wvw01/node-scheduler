//go:build !acceptance

package runtime

func (r *Runtime) barrier() <-chan struct{} { return nil }
