//go:build windows

package store

import (
	"os"
	"os/exec"
	"testing"
)

func TestProcessAliveWindows(t *testing.T) {
	if !processAlive(os.Getpid()) {
		t.Fatal("current Windows process reported dead")
	}

	cmd := exec.Command("cmd.exe", "/c", "exit", "0")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if processAlive(pid) {
		t.Fatal("exited Windows process reported alive")
	}
}
