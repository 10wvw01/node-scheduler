package contract

import (
	"log"
	"time"
)

var base = time.Now()

// Point timestamps are relative to one process only.
func Point(label, fields string, args ...any) {
	log.Printf("point="+label+" ns=%d "+fields, append([]any{time.Since(base).Nanoseconds()}, args...)...)
}
