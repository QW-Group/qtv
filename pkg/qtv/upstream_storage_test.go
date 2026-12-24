package qtv

import (
	"fmt"
	"net"
	"strings"
	"testing"
)

func sourceTestQTV(t *testing.T) *QTV {
	q := &QTV{ctx: t.Context()}
	q.cmd = newQCmd(q)
	q.qvs = newQVarStorage(q)
	q.uss = newUStreamStorage(q)
	q.dss = newDStreamStorage(q)
	return q
}

func TestDownstreamRejectsUserTCPSourcesByDefault(t *testing.T) {
	q := sourceTestQTV(t)
	for _, header := range []string{
		"SOURCE: tcp:relay.example:28000",
		"SOURCE: file:match.mvd@relay.example:28000",
		"DEMO: match.mvd@relay.example:28000",
	} {
		t.Run(header, func(t *testing.T) {
			server, client := net.Pipe()
			defer server.Close()
			defer client.Close()
			ds := &dStream{qtv: q, conn: server, rb: mustByteQueue(256, 64), wb: mustByteQueue(256, 64)}
			if err := ds.setState(dsParsingHeader); err != nil {
				t.Fatal(err)
			}
			if _, err := ds.rb.WriteFull([]byte("QTV\nVERSION: 1\n" + header + "\n\n")); err != nil {
				t.Fatal(err)
			}
			if err := ds.processRead(); err == nil || !strings.Contains(err.Error(), "viewer-selected TCP sources are disabled") {
				t.Fatalf("expected TCP source rejection, got %v", err)
			}
			if got := string(queueBytes(ds.wb)); !strings.Contains(got, "\nPERROR: no stream selected\n") {
				t.Fatalf("unexpected viewer reply: %q", got)
			}
			if ds.linkedUs != nil || q.uss.count() != 0 {
				t.Fatal("rejected request linked or registered an upstream")
			}
		})
	}
}

func TestAllowUserTCPSources(t *testing.T) {
	q := sourceTestQTV(t)

	// Select sources without running the upstreams or dialing any hosts.
	viewer := uStreamOptions{isUser: true}
	const live = "tcp:relay.example:28000"
	const remoteDemo = "file:match.mvd@relay.example:28000"

	local, _, err := q.uss.open("file:match.mvd", true, viewer)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := local.io.(*uStreamFile); !ok {
		t.Fatalf("local demo uses %T", local.io)
	}

	admin, _, err := q.uss.open(live, true, uStreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got, created, err := q.uss.open(fmt.Sprint(admin.id), true, viewer); err != nil || created || got != admin {
		t.Fatalf("selecting operator stream by ID: created=%v, err=%v", created, err)
	}

	q.qvs.Set("allow_user_tcp_sources", "1")
	for _, source := range []string{live, remoteDemo} {
		if us, _, err := q.uss.open(source, true, viewer); err != nil || !us.isTCP() {
			t.Fatalf("enabled viewer source %q: %v", source, err)
		}
	}
	q.qvs.Set("maxchains", "0")
	if _, _, err := q.uss.open(remoteDemo, true, viewer); err == nil {
		t.Error("enabling viewer TCP sources ignored maxchains")
	}
	existing, _, err := q.uss.open(live, true, viewer)
	if err != nil {
		t.Fatalf("direct source with maxchains 0: %v", err)
	}
	q.qvs.Set("allow_user_tcp_sources", "0")
	if _, _, err := q.uss.open(live, true, viewer); err == nil {
		t.Error("viewer could still select a TCP source by address after disabling it")
	}
	if got, created, err := q.uss.open(fmt.Sprint(existing.id), true, viewer); err != nil || created || got != existing {
		t.Fatalf("selecting existing viewer stream by ID after disabling: created=%v, err=%v", created, err)
	}
}
