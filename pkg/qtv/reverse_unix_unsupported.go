//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !solaris

package qtv

import (
	"errors"
	"net"
)

func listenReverseUnix(string) (net.Listener, error) {
	return nil, errors.New("reverse Unix sockets are unsupported on this platform")
}
