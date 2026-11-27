// Package unconfirmed is a copy of common/middleware/factory.go from protocol_dedup
// (see the confirm_cost section of test/README.md), kept as is so the
// benchmark measures the real implementation. Only the package name changes;
// the types are aliases of common/middleware so both versions share them.
package unconfirmed

import "tp-wikimedia/common/middleware"

type (
	Message      = middleware.Message
	ConnSettings = middleware.ConnSettings
	Middleware   = middleware.Middleware
)

var (
	ErrMessageMiddlewareDisconnected = middleware.ErrMessageMiddlewareDisconnected
	ErrMessageMiddlewareMessage      = middleware.ErrMessageMiddlewareMessage
	ErrMessageMiddlewareClose        = middleware.ErrMessageMiddlewareClose
)
