//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly || solaris || aix || illumos || ios || android

package store

import "syscall"

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || err == syscall.EPERM
}
