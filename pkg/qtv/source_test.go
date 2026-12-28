package qtv

import (
	"net"
	"strings"
	"testing"
)

func TestDownstreamBareSource(t *testing.T) {
	for _, tc := range []struct {
		source     string
		wantHeader string
	}{
		{"game:27500", "RECEIVE"},
		{"game:27500@relay:28000", "SOURCE: tcp:game:27500"},
		{"5@relay:28000", "SOURCE: 5"},
	} {
		t.Run(tc.source, func(t *testing.T) {
			q := &QTV{ctx: t.Context()}
			q.cmd = newQCmd(q)
			q.qvs = newQVarStorage(q)
			q.regVars()
			q.uss = newUStreamStorage(q)
			q.dss = newDStreamStorage(q)
			q.qvs.Set("allow_user_tcp_sources", "1")

			// Fill the only slot so the request must reuse this stream without dialing.
			q.qvs.Set("maxservers", "1")
			us, _, err := q.uss.open("tcp:"+tc.source, true, uStreamOptions{isUser: true})
			if err != nil {
				t.Fatal(err)
			}

			server, client := net.Pipe()
			defer server.Close()
			defer client.Close()
			ds := &dStream{qtv: q, conn: server, rb: mustByteQueue(256, 64), wb: mustByteQueue(256, 64)}
			if err := ds.setState(dsParsingHeader); err != nil {
				t.Fatal(err)
			}
			if _, err := ds.rb.WriteFull([]byte("QTV\nVERSION: 1\nSOURCE: " + tc.source + "\n\n")); err != nil {
				t.Fatal(err)
			}
			if err := ds.processRead(); err != nil {
				t.Fatal(err)
			}
			if ds.linkedUs != us {
				t.Fatalf("viewer did not reuse %q", us.server)
			}
			if err := us.sendQTVConnectionRequest("", ""); err != nil {
				t.Fatal(err)
			}
			if got := string(queueBytes(us.wb)); !strings.Contains(got, "\n"+tc.wantHeader+"\n") {
				t.Fatalf("upstream request %q missing %q", got, tc.wantHeader)
			}
		})
	}
}

func TestSourceFromServerAddress(t *testing.T) {
	for server, want := range map[string]string{
		"tcp:game:27500":                 "",
		"tcp:@relay:28000":               "",
		"tcp:game:27500@relay:28000":     "tcp:game:27500",
		"tcp:tcp:game:27500@relay:28000": "tcp:game:27500",
		"tcp:5@relay:28000":              "5",
		"tcp:5@near:28000@far:28000":     "tcp:5@near:28000",
		"tcp:game:27500@a:28000@b:28000": "tcp:game:27500@a:28000",
		"file:match.mvd@relay:28000":     "file:match.mvd",
		"tcp:file:match.mvd@relay:28000": "file:match.mvd",
	} {
		us := &uStream{server: server}
		if got := us.sourceFromServerAddress(); got != want {
			t.Errorf("source for %q = %q, want %q", server, got, want)
		}
	}
}

func TestSourceWithProtocol(t *testing.T) {
	for src, want := range map[string]string{
		"game:27500":             "tcp:game:27500",
		"[::1]:27500":            "tcp:[::1]:27500",
		"game:27500@relay:28000": "tcp:game:27500@relay:28000",
		"5@relay:28000":          "tcp:5@relay:28000",
		"5":                      "5",
		"tcp:game:27500":         "tcp:game:27500",
		"file:match.mvd":         "file:match.mvd",
		"unknown":                "unknown",
		"bad@relay:28000":        "bad@relay:28000",
		"game:65536":             "game:65536",
		":27500":                 ":27500",
	} {
		if got := sourceWithProtocol(src); got != want {
			t.Errorf("sourceWithProtocol(%q) = %q, want %q", src, got, want)
		}
	}
}
