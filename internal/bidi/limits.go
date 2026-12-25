package bidi

import "time"

const (
	MaxPending = 256
	MaxTimeout = 10 * time.Second // hard request cap of api-gateway
)
