//go:build darwin

package sandbox

import (
	"bytes"
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// filesystemSpelling is the path as the volume itself spells it. On a
// case-insensitive APFS volume /code/Weft and /code/weft open one directory,
// and symlink resolution keeps whichever spelling it was given; F_GETPATH
// answers with the names the directory entries carry, so every spelling of
// one checkout yields one canonical path and one repository_id.
// O_EVTONLY opens for the descriptor alone, so a checkout the daemon may not
// list still resolves.
func filesystemSpelling(path string) (string, error) {
	fd, err := unix.Open(path, unix.O_EVTONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", &os.PathError{Op: "open", Path: path, Err: err}
	}
	defer unix.Close(fd)
	buf := make([]byte, unix.PathMax)
	// buf is on the goroutine's stack, which the runtime may move. It holds buf
	// still for the call only where the conversion to uintptr is in the system
	// call's own argument list; through FcntlInt's int the kernel can write to
	// where buf was.
	if _, _, errno := unix.Syscall(unix.SYS_FCNTL, uintptr(fd), unix.F_GETPATH, uintptr(unsafe.Pointer(&buf[0]))); errno != 0 {
		return "", fmt.Errorf("F_GETPATH %s: %w", path, errno)
	}
	if end := bytes.IndexByte(buf, 0); end >= 0 {
		buf = buf[:end]
	}
	return string(buf), nil
}
