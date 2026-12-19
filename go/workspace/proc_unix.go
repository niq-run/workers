//go:build unix

package workspace

import (
	"errors"
	"os"
	"syscall"
)

// detachedProcAttr puts the background worker in its own session, so closing
// the launching terminal does not send it SIGHUP.
func detachedProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setsid: true}
}

// terminateProcess asks the daemon to shut down gracefully (SIGTERM is handled
// like Ctrl+C: stop the worker and persist the final snapshot).
func terminateProcess(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Signal(syscall.SIGTERM)
}

func processAlive(pid int) bool {
	if pid <= 1 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
