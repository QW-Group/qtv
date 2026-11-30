//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package qtv

import (
	"bufio"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

type reverseUnixAcceptErrorOnce struct {
	net.Listener
	acceptError syscall.Errno
}

func (l *reverseUnixAcceptErrorOnce) Accept() (net.Conn, error) {
	if err := l.acceptError; err != 0 {
		l.acceptError = 0
		return nil, &net.OpError{Op: "accept", Net: "unix", Addr: l.Addr(), Err: os.NewSyscallError("accept", err)}
	}
	return l.Listener.Accept()
}

func TestReverseUnixListenerRetriesAccept(t *testing.T) {
	dir, err := os.MkdirTemp("", "qtv-unix-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "reverse.sock")
	listener, err := listenReverseUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	q, dialTCP := startReverseTestQTV(t, nil, &reverseUnixAcceptErrorOnce{Listener: listener, acceptError: syscall.EMFILE})

	authenticate := func(conn net.Conn, reader *bufio.Reader) {
		t.Helper()
		proof := reverseTestHMAC(t, reverseTestChallenge(t, conn, reader))
		reverseTestWrite(t, conn, reverseTestProof(proof)+testReverseBegin)
		if got := reverseTestReadHeader(t, reader); !strings.Contains(got, "\nREVERSED\n") {
			t.Fatalf("reverse authentication over %s failed: %q", conn.LocalAddr().Network(), got)
		}
	}
	unixConn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer unixConn.Close()
	if err := unixConn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	authenticate(unixConn, bufio.NewReader(unixConn))

	tcpConn, reader := dialTCP()
	authenticate(tcpConn, reader)
	reverseTestWaitCount(t, q.uss.count, 2)
}

func TestReverseUnixListenerLogsPermanentAcceptError(t *testing.T) {
	out := reverseTestTrace(t, func() {
		dir, err := os.MkdirTemp("", "qtv-unix-")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)

		failed, err := listenReverseUnix(filepath.Join(dir, "failed.sock"))
		if err != nil {
			t.Fatal(err)
		}
		defer failed.Close()
		dss := &dStreamStorage{}
		failingListener := &reverseUnixAcceptErrorOnce{Listener: failed, acceptError: syscall.EBADF}
		if err := dss.accept(t.Context(), failingListener, qtvTransportUnix); !errors.Is(err, syscall.EBADF) {
			t.Fatalf("Accept returned %v, want EBADF", err)
		}

		closed, err := listenReverseUnix(filepath.Join(dir, "closed.sock"))
		if err != nil {
			t.Fatal(err)
		}
		if err := closed.Close(); err != nil {
			t.Fatal(err)
		}
		if err := dss.accept(t.Context(), closed, qtvTransportUnix); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Accept returned %v, want net.ErrClosed", err)
		}
	})
	if out == nil {
		return
	}
	logOutput := string(out)
	if strings.Count(logOutput, `"level":"error"`) != 1 ||
		!strings.Contains(logOutput, "Unix reverse listener stopped accepting connections") ||
		!strings.Contains(logOutput, syscall.EBADF.Error()) ||
		!strings.Contains(logOutput, "failed.sock") ||
		strings.Contains(logOutput, "closed.sock") {
		t.Fatalf("expected a single error log for the failed Unix listener, got %s", out)
	}
}

func TestReverseUnixListenerUsesSeparateHandshakeLimit(t *testing.T) {
	dir, err := os.MkdirTemp("", "qtv-unix-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "reverse.sock")
	listener, err := listenReverseUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	q, dialTCP := startReverseTestQTV(t, nil, listener)
	q.qvs.Set("maxservers", "2")

	authenticate := func(conn net.Conn, reader *bufio.Reader) string {
		t.Helper()
		proof := reverseTestHMAC(t, reverseTestChallenge(t, conn, reader))
		reverseTestWrite(t, conn, reverseTestProof(proof)+testReverseBegin)
		return reverseTestReadHeader(t, reader)
	}
	tcp, reader := dialTCP()
	if got := authenticate(tcp, reader); !strings.Contains(got, "\nREVERSED\n") {
		t.Fatalf("TCP source was not registered: %q", got)
	}
	for range maxPendingQTVHandshakes {
		conn, _ := dialTCP()
		reverseTestWrite(t, conn, "QTV\n")
	}
	reverseTestWaitPending(t, q.dss, qtvTransportTCP, maxPendingQTVHandshakes)

	dialUnix := func() (net.Conn, *bufio.Reader) {
		t.Helper()
		conn, err := net.Dial("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		return conn, bufio.NewReader(conn)
	}
	unixConn, reader := dialUnix()
	if got := authenticate(unixConn, reader); !strings.Contains(got, "\nREVERSED\n") {
		t.Fatalf("Unix source was not registered with the TCP handshake limit full: %q", got)
	}
	reverseTestWaitPending(t, q.dss, qtvTransportTCP, maxPendingQTVHandshakes)
	reverseTestWaitCount(t, q.uss.count, 2)

	unixConn, reader = dialUnix()
	if got := authenticate(unixConn, reader); !strings.Contains(got, "PERROR: reverse upstream unavailable") {
		t.Fatalf("Unix source did not respect the shared maxservers limit: %q", got)
	}
	reverseTestWaitPending(t, q.dss, qtvTransportUnix, 0)
}

func TestReverseUnixListener(t *testing.T) {
	dir, err := os.MkdirTemp("", "qtv-unix-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "reverse.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}

	args := []string{
		"qtv", "listen_address", "127.0.0.1:0", ";",
		"address", "proxy.example.net:28000", ";",
		"demo_dir", dir, ";",
		"qtv_reverse_secret", testReverseSecret, ";",
		"qtv_reverse_unix_socket", path,
	}
	q, err := NewQTV(t.Context(), nil, args)
	if err != nil {
		t.Fatal(err)
	}
	q.qvs.Set("masters", "")
	done := make(chan struct{})
	var serveErr error
	go func() {
		serveErr = q.ListenAndServe()
		close(done)
	}()
	defer func() {
		q.Stop()
		select {
		case <-done:
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Errorf("Unix socket remained after shutdown: %v", err)
			}
			if _, err := os.Stat(path + ".lock"); err != nil {
				t.Errorf("Unix socket lock file did not persist: %v", err)
			}
		case <-time.After(4 * time.Second):
			t.Error("QTV did not stop")
		}
	}()

	dial := func() (net.Conn, *bufio.Reader) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for {
			conn, err := net.Dial("unix", path)
			if err == nil {
				if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
					conn.Close()
					t.Fatal(err)
				}
				return conn, bufio.NewReader(conn)
			}
			if time.Now().After(deadline) {
				t.Fatalf("dial Unix listener: %v", err)
			}
			select {
			case <-done:
				t.Fatalf("Go QTV failed to start with a stale socket: %v", serveErr)
			case <-time.After(time.Millisecond):
			}
		}
	}

	for _, id := range []string{"1", "2"} {
		conn, reader := dial()
		defer conn.Close()
		proof := reverseTestHMAC(t, reverseTestChallenge(t, conn, reader))
		reverseTestWrite(t, conn, reverseTestProof(proof)+testReverseBegin)
		got := reverseTestReadHeader(t, reader)
		streamID := "\\streamid\\" + id
		if !strings.Contains(got, "\nREVERSED\n") ||
			!(strings.Contains(got, streamID+"\\") || strings.Contains(got, streamID+"\"")) {
			t.Fatalf("expected reverse stream %s, got %q", id, got)
		}
	}
	reverseTestWaitCount(t, q.uss.count, 2)

	other, err := listenReverseUnix(path)
	if err == nil {
		other.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "lock reverse socket") {
		t.Fatalf("second QTV did not report the held lock: %v", err)
	}

	conn, reader := dial()
	defer conn.Close()
	reverseTestWrite(t, conn, "QTV\nVERSION: 1\nSOURCELIST\n\n")
	if got, err := io.ReadAll(reader); len(got) != 0 || err != nil {
		t.Fatalf("Unix listener accepted a viewer request: %q, %v", got, err)
	}

	conn, reader = dial()
	defer conn.Close()
	reverseTestChallenge(t, conn, reader)
	reverseTestWrite(t, conn, reverseTestProof(strings.Repeat("0", 64)))
	if got := reverseTestReadHeader(t, reader); !strings.Contains(got, "PERROR: reverse authentication failed") {
		t.Fatalf("Unix listener accepted an invalid proof: %q", got)
	}
	reverseTestWaitCount(t, q.uss.count, 2)
}

func TestReverseUnixListenerPreservesExistingPaths(t *testing.T) {
	for _, kind := range []string{"live socket", "regular file", "symlink", "lock symlink", "writable directory"} {
		t.Run(kind, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "qtv-unix-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			path := filepath.Join(dir, "reverse.sock")
			protected := path
			switch kind {
			case "live socket":
				listener, err := net.Listen("unix", path)
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
			case "regular file":
				if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "symlink", "lock symlink":
				if kind == "lock symlink" {
					protected += ".lock"
				}
				if err := os.Symlink("missing-target", protected); err != nil {
					t.Fatal(err)
				}
			case "writable directory":
				if err := os.Chmod(dir, 0o770); err != nil {
					t.Fatal(err)
				}
				protected = dir
			}
			before, err := os.Lstat(protected)
			if err != nil {
				t.Fatal(err)
			}
			listener, err := listenReverseUnix(path)
			if err == nil {
				listener.Close()
				t.Fatalf("Go QTV unexpectedly started with %s", kind)
			}
			after, err := os.Lstat(protected)
			if err != nil || !os.SameFile(before, after) {
				t.Fatalf("path %q was removed or replaced: %v", protected, err)
			}
			if kind == "live socket" {
				conn, err := net.DialTimeout("unix", path, time.Second)
				if err != nil {
					t.Fatalf("existing listener is unreachable: %v", err)
				}
				conn.Close()
			}
		})
	}
}
