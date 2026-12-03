//go:build windows

package lineedit

import (
	"os"
	"syscall"
	"unsafe"
)

const enableVirtualTerminalProcessing = 0x0004

// setupConsole включает VT-обработку вывода и UTF-8 в консоли Windows
// (ввод в VT-режим уже переведён term.MakeRaw).
func setupConsole(out *os.File) func() {
	fd := int(out.Fd())
	k32 := syscall.NewLazyDLL("kernel32.dll")
	getMode := k32.NewProc("GetConsoleMode")
	setMode := k32.NewProc("SetConsoleMode")
	getCP := k32.NewProc("GetConsoleCP")
	setCP := k32.NewProc("SetConsoleCP")
	getOCP := k32.NewProc("GetConsoleOutputCP")
	setOCP := k32.NewProc("SetConsoleOutputCP")

	var mode uint32
	r, _, _ := getMode.Call(uintptr(fd), uintptr(unsafe.Pointer(&mode)))
	hadMode := r != 0
	inCP, _, _ := getCP.Call()
	outCP, _, _ := getOCP.Call()
	if hadMode {
		setMode.Call(uintptr(fd), uintptr(mode|enableVirtualTerminalProcessing))
	}
	setCP.Call(65001)
	setOCP.Call(65001)

	return func() {
		setCP.Call(inCP)
		setOCP.Call(outCP)
		if hadMode {
			setMode.Call(uintptr(fd), uintptr(mode))
		}
	}
}
