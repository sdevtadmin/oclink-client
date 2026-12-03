//go:build !windows

package lineedit

import "os"

// setupConsole на unix ничего не меняет: терминал уже понимает VT и UTF-8.
func setupConsole(*os.File) func() { return func() {} }
