//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package qtv

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

type reverseUnixListener struct {
	*net.UnixListener
	lock      *os.File
	closeOnce sync.Once
	closeErr  error
}

func (l *reverseUnixListener) Close() error {
	l.closeOnce.Do(func() {
		// Keep the lock until Close has removed the socket's pathname.
		l.closeErr = errors.Join(l.UnixListener.Close(), l.lock.Close())
	})
	return l.closeErr
}

func listenReverseUnix(path string) (net.Listener, error) {
	lock, err := lockReverseUnixSocket(path)
	if err != nil {
		return nil, fmt.Errorf("lock reverse socket: %w", err)
	}

	if err := prepareReverseUnixPath(path); err != nil {
		lock.Close()
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		lock.Close()
		return nil, err
	}
	return &reverseUnixListener{UnixListener: listener, lock: lock}, nil
}

func lockReverseUnixSocket(path string) (*os.File, error) {
	dir, _ := filepath.Split(path)
	var stat unix.Stat_t
	if err := unix.Stat(dir, &stat); err != nil {
		return nil, fmt.Errorf("inspect directory %q: %w", dir, err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFDIR || int(stat.Uid) != os.Geteuid() || stat.Mode&0o022 != 0 {
		return nil, fmt.Errorf("directory %q must be owned by Go QTV's user and writable only by that user", dir)
	}

	// Keep the lock file at a stable pathname so every process locks the same inode.
	lockPath := path + ".lock"
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = fmt.Errorf("%q is not a regular file", lockPath)
	}
	if err == nil {
		err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	}
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("%q: %w", lockPath, err)
	}
	return file, nil
}

// Check the path before bind, which can follow a symlink on some platforms.
// The caller holds the reverse socket lock across the probe, removal and bind.
func prepareReverseUnixPath(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%q is not a Unix socket", path)
	}

	conn, err := net.DialTimeout("unix", path, 250*time.Millisecond)
	if err == nil {
		conn.Close()
		return fmt.Errorf("a process is already listening on %q", path)
	}
	if !errors.Is(err, unix.ECONNREFUSED) {
		return err
	}

	// A listener that does not use our lock may have replaced the socket.
	current, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(info, current) {
		return fmt.Errorf("Unix socket %q changed during startup", path)
	}
	return os.Remove(path)
}
