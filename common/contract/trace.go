package contract

import (
	"log"
	"time"
)

var base = time.Now()

// ns is process-relative. unix_ns supports correlation on a shared host.
func Point(label, fields string, args ...any) {
	log.Printf("point="+label+" ns=%d unix_ns=%d "+fields, append([]any{time.Since(base).Nanoseconds(), time.Now().UnixNano()}, args...)...)
}
