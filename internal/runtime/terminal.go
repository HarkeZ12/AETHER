package runtime

import (
	"os/signal"
	"syscall"
	"unsafe"
)

// foregroundGroup returns the process group in the foreground of the terminal
// on fd. ok is false if fd is not this process's controlling terminal.
func foregroundGroup(fd int) (group int, ok bool) {
	var g int32
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd),
		syscall.TIOCGPGRP, uintptr(unsafe.Pointer(&g)))
	return int(g), errno == 0
}

// reclaimTerminal puts this process's group back in the foreground. A
// background process that tries this is stopped by SIGTTOU unless it ignores it.
func reclaimTerminal(fd int) {
	signal.Ignore(syscall.SIGTTOU)
	defer signal.Reset(syscall.SIGTTOU)
	group := int32(syscall.Getpgrp())
	syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd),
		syscall.TIOCSPGRP, uintptr(unsafe.Pointer(&group)))
}
