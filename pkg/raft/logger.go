package raft

import (
	"fmt"
	"log"
	"os"
	"sync/atomic"
	"time"
)

var (
	debugFlag atomic.Bool
	logStart  = time.Now()
)

func init() {
	if v := os.Getenv("RAFT_DEBUG"); v == "1" || v == "true" {
		debugFlag.Store(true)
	}
}

// SetDebug enables or disables structured Raft debug logging at runtime.
func SetDebug(enabled bool) {
	debugFlag.Store(enabled)
}

func debugEnabled() bool {
	return debugFlag.Load()
}

func debugLog(term, id int, role string, format string, args ...any) {
	if !debugEnabled() {
		return
	}
	elapsed := time.Since(logStart)
	ms := elapsed.Milliseconds()
	prefix := fmt.Sprintf("%02d:%02d.%03d [T=%d S=%d %s] ", ms/60000, (ms/1000)%60, ms%1000, term, id, role)
	log.Print(prefix + fmt.Sprintf(format, args...))
}
