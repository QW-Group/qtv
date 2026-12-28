package qtv

import (
	"net"
	"slices"
	"testing"
)

type heartbeatRecorder struct {
	net.PacketConn
	sent []string
}

func (c *heartbeatRecorder) WriteTo(p []byte, addr net.Addr) (int, error) {
	c.sent = append(c.sent, addr.String())
	return len(p), nil
}

func TestMasterLookupRecovery(t *testing.T) {
	q := queueTestQTV()
	q.dss = &dStreamStorage{}
	sv := newUdpSv(q)
	conn := &heartbeatRecorder{}
	sv.conn = conn

	check := func(stage string, want ...string) {
		t.Helper()
		conn.sent = nil
		sv.mastersUpdate(false)
		sv.mastersHeartBeat()
		if !slices.Equal(conn.sent, want) {
			t.Errorf("%s: sent to %v, want %v", stage, conn.sent, want)
		}
	}

	// Heartbeats alone cannot distinguish a successful retry from a cached address.
	checkRetry := func(stage string, want bool) {
		t.Helper()
		if got := sv.masters["127.0.0.1"].retry; got != want {
			t.Errorf("%s: retry = %t, want %t", stage, got, want)
		}
	}

	// An incompatible address family forces ResolveUDPAddr to fail without DNS.
	q.qvs.Set("masters", "127.0.0.1 127.0.0.1")
	q.qvs.Set("network", "6")
	check("failed startup")
	q.qvs.Set("network", "4")
	check("next heartbeat", "127.0.0.1:27000")
	checkRetry("startup recovery", false)

	q.qvs.Set("network", "6")
	sv.mastersUpdate(true)
	checkRetry("failed daily refresh", true)
	check("failed retry", "127.0.0.1:27000")
	checkRetry("failed retry", true)
	q.qvs.Set("network", "4")
	check("refresh recovery", "127.0.0.1:27000")
	checkRetry("refresh recovery", false)

	q.qvs.Set("masters", "127.0.0.1 [::ffff:127.0.0.1]")
	check("duplicate address", "127.0.0.1:27000")
	q.qvs.Set("network", "6")
	q.qvs.Set("masters", "127.0.0.2")
	check("removed master")
	q.qvs.Set("network", "4")
	check("replacement", "127.0.0.2:27000")
	q.qvs.Set("masters", "")
	check("disabled")
}
