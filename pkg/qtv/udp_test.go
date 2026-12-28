package qtv

import (
	"bufio"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func startUDPTestQTV(t *testing.T, addr string, extra ...string) *QTV {
	t.Helper()
	t.Chdir(t.TempDir())
	if err := os.WriteFile("qtv.cfg", []byte("masters \"\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("demos", 0700); err != nil {
		t.Fatal(err)
	}
	console := make(chan string)
	args := []string{"qtv", "network", "4", ";", "listen_address", addr, ";"}
	q, err := NewQTV(t.Context(), console, append(args, extra...))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- q.ListenAndServe() }()

	// The main loop reads console commands only after the listeners are ready.
	select {
	case console <- "":
	case err := <-done:
		t.Fatalf("QTV exited during startup: %v", err)
	case <-time.After(4 * time.Second):
		q.Stop()
		t.Fatal("QTV did not start")
	}
	t.Cleanup(func() {
		q.Stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("QTV shutdown: %v", err)
			}
		case <-time.After(4 * time.Second):
			t.Error("QTV did not stop")
		}
	})
	return q
}

func TestUDPDefaultRespondsToPing(t *testing.T) {
	runIsolatedTest(t, func() {
		q := startUDPTestQTV(t, "127.0.0.1:0")
		if q.udpSv.conn == nil {
			t.Fatal("no UDP listener with default settings")
		}
		c, err := net.Dial("udp4", q.udpSv.conn.LocalAddr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write([]byte("\xff\xff\xff\xffping")); err != nil {
			t.Fatal(err)
		}
		var reply [16]byte
		n, err := c.Read(reply[:])
		if err != nil || string(reply[:n]) != a2a_ack {
			t.Fatalf("UDP ping reply = %q, err = %v", reply[:n], err)
		}
	})
}

func TestUDPDisabledKeepsTCPServices(t *testing.T) {
	runIsolatedTest(t, func() {
		udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { udp.Close() })
		addr := udp.LocalAddr().String()
		q := startUDPTestQTV(t, addr, "udp_enabled", "0", ";",
			"address", addr, ";", reverseSecretVar, testReverseSecret)
		q.qvs.Set("udp_enabled", "1")
		if q.qvs.Get("udp_enabled").Bool {
			t.Fatal("udp_enabled changed after startup")
		}

		client := http.Client{Timeout: 2 * time.Second}
		resp, err := client.Head("http://" + addr + "/nowplaying/")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		client.CloseIdleConnections()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("nowplaying returned %s", resp.Status)
		}

		dial := func() (net.Conn, *bufio.Reader) {
			t.Helper()
			c, err := net.DialTimeout("tcp4", addr, 2*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.Close() })
			if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			return c, bufio.NewReader(c)
		}
		source, r := dial()
		proof := reverseTestHMAC(t, reverseTestChallenge(t, source, r))
		reverseTestWrite(t, source, reverseTestProof(proof)+testReverseBegin)
		if got := reverseTestReadHeader(t, r); !strings.Contains(got, "\nREVERSED\n") {
			t.Fatalf("reverse source rejected: %q", got)
		}
		viewer, r := dial()
		reverseTestWrite(t, viewer, "QTV\nVERSION: 1\nSOURCE: 1\n\n")
		if got := reverseTestReadHeader(t, r); !strings.Contains(got, "\nBEGIN: ") {
			t.Fatalf("viewer could not open the reverse source: %q", got)
		}
	})
}
