//go:build windows

package store

import "golang.org/x/sys/windows"

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		switch err {
		case windows.ERROR_ACCESS_DENIED:
			return true
		case windows.ERROR_INVALID_PARAMETER, windows.ERROR_FILE_NOT_FOUND, windows.ERROR_INVALID_HANDLE:
			return false
		default:
			return true
		}
	}
	defer windows.CloseHandle(handle)
	status, err := windows.WaitForSingleObject(handle, 0)
	if err != nil {
		return true
	}
	switch status {
	case uint32(windows.WAIT_OBJECT_0), uint32(windows.WAIT_ABANDONED):
		return false
	case uint32(windows.WAIT_TIMEOUT):
		return true
	default:
		return true
	}
}
