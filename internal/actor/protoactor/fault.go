//go:build !acceptance

package protoactor

func faultReply(kind string, send func()) { send() }
