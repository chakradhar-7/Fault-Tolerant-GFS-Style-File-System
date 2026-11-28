// Package failpoint implements named crash points.
//
// Code calls Inject("M4") at a point of interest. When that failpoint is armed
// the process kills itself with SIGKILL: no deferred functions run and no
// buffers are flushed, exactly like a real crash. Failpoints are armed through
// the GFS_FAILPOINTS environment variable ("M4=crash,P1=crash:2") or at run
// time through the Admin RPC service.
package failpoint

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type state struct {
	skip int // hits to let through before firing
}

var (
	mu    sync.Mutex
	armed = map[string]*state{}
)

func init() {
	spec := os.Getenv("GFS_FAILPOINTS")
	if spec == "" {
		return
	}
	for _, item := range strings.Split(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		name, action, _ := strings.Cut(item, "=")
		act, skipStr, _ := strings.Cut(action, ":")
		skip, _ := strconv.Atoi(skipStr)
		if act == "" {
			act = "crash"
		}
		Arm(name, act, skip)
	}
}

// Arm enables (action "crash") or disables (action "off") a failpoint. The
// failpoint fires on hit number skip+1.
func Arm(name, action string, skip int) error {
	mu.Lock()
	defer mu.Unlock()
	switch action {
	case "crash":
		armed[name] = &state{skip: skip}
	case "off", "":
		delete(armed, name)
	default:
		return fmt.Errorf("failpoint: unknown action %q", action)
	}
	return nil
}

// Active reports whether the failpoint should fire on this hit, consuming the
// hit. Callers that need custom behaviour (a torn write) use Active + Crash.
func Active(name string) bool {
	mu.Lock()
	defer mu.Unlock()
	s, ok := armed[name]
	if !ok {
		return false
	}
	if s.skip > 0 {
		s.skip--
		return false
	}
	delete(armed, name)
	return true
}

// Inject crashes the process if the failpoint is armed.
func Inject(name string) {
	if Active(name) {
		Crash(name)
	}
}

// Crash kills the current process immediately with SIGKILL.
func Crash(name string) {
	fmt.Fprintf(os.Stderr, "%s FAILPOINT %s: crashing (SIGKILL)\n", time.Now().Format("15:04:05.000"), name)
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	// Process 1 in a container ignores signals it sends itself, so the kill
	// above may do nothing there. Exit just as abruptly instead: os.Exit runs
	// no deferred functions and flushes nothing.
	os.Exit(137)
}
