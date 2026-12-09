package qtv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/qw-group/qtv/pkg/info"
)

// serverInfoTestPairs returns n keys, every fifth a star key, with values of
// size bytes or a few less.
func serverInfoTestPairs(n, size int) []info.Pair {
	pairs := make([]info.Pair, n)
	for i := range pairs {
		key := fmt.Sprintf("key%03d", i)
		if i%5 == 0 {
			key = "*" + key
		}
		value := fmt.Sprintf("%03d%s", i, strings.Repeat("v", size-3-i%8))
		pairs[i] = info.Pair{Key: key, Value: value}
	}
	return pairs
}

// serverInfoTestKeys returns the keys of pairs in their order.
func serverInfoTestKeys(pairs []info.Pair) []string {
	keys := make([]string, len(pairs))
	for i, p := range pairs {
		keys[i] = p.Key
	}
	return keys
}

// serverInfoTestFeed gives the source a serverinfo the way a server sends one: a
// string of at most 511 characters, then one svc_serverinfo for each other key.
func serverInfoTestFeed(t *testing.T, q *qProtocol, hostname string, pairs []info.Pair) {
	t.Helper()
	s := ""
	if hostname != "" {
		s = `\hostname\` + hostname
	}
	i := 0
	for ; i < len(pairs) && len(s)+len(pairs[i].Key)+len(pairs[i].Value)+2 <= maxFullServerInfo; i++ {
		s += `\` + pairs[i].Key + `\` + pairs[i].Value
	}
	stuff := append([]byte{byte(svc_stufftext)}, "fullserverinfo \""+s+"\"\n\x00"...)
	if err := q.readMessage(stuff, mvdMsgRead, playersMaskAll); err != nil {
		t.Fatal(err)
	}
	for _, p := range pairs[i:] {
		serverInfoTestUpdate(t, q, p.Key, p.Value)
	}
}

// serverInfoTestUpdate gives the source one svc_serverinfo.
func serverInfoTestUpdate(t *testing.T, q *qProtocol, key, value string) {
	t.Helper()
	b := append([]byte{byte(svc_serverinfo)}, key...)
	b = append(b, 0)
	b = append(b, value...)
	b = append(b, 0)
	if err := q.readMessage(b, mvdMsgRead, playersMaskAll); err != nil {
		t.Fatal(err)
	}
}

// serverInfoTestValues returns the keys and values of an info string.
func serverInfoTestValues(s string) map[string]string {
	values := map[string]string{}
	tokens := strings.Split(s, `\`)
	for i := 1; i+1 < len(tokens); i += 2 {
		values[tokens[i]] = tokens[i+1]
	}
	return values
}

// serverInfoTestWire is the serverinfo that a viewer's wire carries.
type serverInfoTestWire struct {
	full       []string    // Every fullserverinfo string, in wire order.
	updates    []info.Pair // Every svc_serverinfo pair, in wire order.
	maxPayload int         // The largest record payload.
}

// serverInfoTestScan walks the MVD records of a viewer's wire.
func serverInfoTestScan(t *testing.T, data []byte) serverInfoTestWire {
	t.Helper()
	var w serverInfoTestWire
	prefix := append([]byte{byte(svc_stufftext)}, `fullserverinfo "`...)
	for len(data) > 0 {
		if len(data) < 2 {
			t.Fatal("short MVD header")
		}
		kind := mvdMsgType(data[1]) & mvdMsgMask
		if kind == mvdMsgSet {
			if len(data) < 10 {
				t.Fatal("short MVD set record")
			}
			data = data[10:]
			continue
		}
		header := 6
		if kind == mvdMsgMulti {
			header = 10
		}
		if len(data) < header {
			t.Fatal("short MVD length header")
		}
		n := int(binary.LittleEndian.Uint32(data[header-4 : header]))
		if n > len(data)-header {
			t.Fatalf("MVD record of %d bytes, only %d left", n, len(data)-header)
		}
		payload := data[header : header+n]
		data = data[header+n:]
		w.maxPayload = max(w.maxPayload, n)

		for rest := payload; ; {
			at := bytes.Index(rest, prefix)
			if at < 0 {
				break
			}
			rest = rest[at+len(prefix):]
			end := bytes.IndexByte(rest, 0)
			if end < 0 || !bytes.HasSuffix(rest[:end], []byte("\"\n")) {
				t.Fatalf("fullserverinfo stufftext %q is not terminated by a quote and a newline", rest)
			}
			w.full = append(w.full, string(rest[:end-2]))
			rest = rest[end:]
		}
		if len(payload) == 0 || payload[0] != byte(svc_serverinfo) {
			continue
		}
		for len(payload) > 0 {
			if payload[0] != byte(svc_serverinfo) {
				t.Fatalf("svc %d in a record of svc_serverinfo", payload[0])
			}
			fields := bytes.SplitN(payload[1:], []byte{0}, 3)
			if len(fields) != 3 {
				t.Fatalf("unterminated svc_serverinfo %q", payload)
			}
			w.updates = append(w.updates, info.Pair{Key: string(fields[0]), Value: string(fields[1])})
			payload = fields[2]
		}
	}
	return w
}

// serverInfoTestInOrder reports whether keys appear in order, not necessarily next to each other.
func serverInfoTestInOrder(keys, order []string) bool {
	for _, k := range order {
		if len(keys) > 0 && keys[0] == k {
			keys = keys[1:]
		}
	}
	return len(keys) == 0
}

// serverInfoTestCheckFull checks one fullserverinfo string against the source values and
// the order of arrival, and returns the keys after *qtv and hostname.
func serverInfoTestCheckFull(t *testing.T, s string, values map[string]string, order []string) []string {
	t.Helper()
	if len(s) > maxFullServerInfo {
		t.Fatalf("fullserverinfo has %d characters, want at most %d", len(s), maxFullServerInfo)
	}
	tokens := strings.Split(s, `\`)
	if tokens[0] != "" || len(tokens)%2 != 1 {
		t.Fatalf("fullserverinfo %q is not made of whole pairs", s)
	}
	var keys []string
	for i := 1; i < len(tokens); i += 2 {
		if want := values[tokens[i]]; tokens[i+1] != want || want == "" {
			t.Fatalf("fullserverinfo %s = %q, want %q", tokens[i], tokens[i+1], want)
		}
		keys = append(keys, tokens[i])
	}
	if len(keys) < 2 || keys[0] != "*qtv" || keys[1] != "hostname" {
		t.Fatalf("fullserverinfo starts with %q, want *qtv and hostname", keys[:min(len(keys), 2)])
	}
	if !serverInfoTestInOrder(keys[2:], order) {
		t.Fatalf("fullserverinfo keys %q are not in the order of arrival", keys[2:])
	}
	return keys[2:]
}

func TestSignonServerInfoLarge(t *testing.T) {
	for _, size := range []struct {
		name  string
		pairs int
	}{{"1500 bytes", 33}, {"9 KB", 200}} {
		for _, rd := range []bool{false, true} {
			for _, ext := range []uint32{0, qtvEzQuakeExtDownload} {
				t.Run(fmt.Sprintf("%s/RD=%v/download=%v", size.name, rd, ext != 0), func(t *testing.T) {
					q := rdWriterSource(t, false)
					if !rd {
						q.extFlagsFTE2 = 0
					}
					pairs := serverInfoTestPairs(size.pairs, 40)
					serverInfoTestFeed(t, q, "server", pairs)
					viewer := rdTestViewer(q, ext)
					rdTestSignon(t, viewer)
					serverInfoTestCheckSignon(t, q, queueBytes(viewer.wb), pairs)
				})
			}
		}
	}
}

// serverInfoTestCheckSignon checks the serverinfo of a signon with one header.
func serverInfoTestCheckSignon(t *testing.T, q *qProtocol, wire []byte, pairs []info.Pair) {
	t.Helper()
	values := serverInfoTestValues(q.serverInfo.String())
	order := serverInfoTestKeys(pairs)
	w := serverInfoTestScan(t, wire)
	if len(w.full) != 1 {
		t.Fatalf("%d fullserverinfo strings, want 1", len(w.full))
	}
	sent := map[string]int{}
	for _, key := range serverInfoTestCheckFull(t, w.full[0], values, order) {
		sent[key]++
	}
	updated := serverInfoTestKeys(w.updates)
	for _, p := range w.updates {
		if want := values[p.Key]; p.Value != want {
			t.Fatalf("svc_serverinfo %s = %q, want %q", p.Key, p.Value, want)
		}
		sent[p.Key]++
	}
	if !serverInfoTestInOrder(updated, order) {
		t.Fatalf("svc_serverinfo keys %q are not in the order of arrival", updated)
	}
	for _, key := range order {
		if sent[key] != 1 {
			t.Fatalf("key %s sent %d times, want once", key, sent[key])
		}
	}
	if len(sent) != len(order) {
		t.Fatalf("%d keys sent besides *qtv and hostname, want %d", len(sent), len(order))
	}
	if w.maxPayload > maxMsgSize {
		t.Fatalf("largest record = %d bytes, want at most %d", w.maxPayload, maxMsgSize)
	}

	got, _ := rdTestDecodeSnapshot(t, wire)
	for _, p := range pairs {
		if v := got.serverInfo.Get(p.Key); v != p.Value {
			t.Fatalf("viewer %s = %q, want %q", p.Key, v, p.Value)
		}
	}
	if n := len(serverInfoTestValues(got.serverInfo.String())); n != len(pairs)+2 {
		t.Fatalf("viewer holds %d keys, want %d", n, len(pairs)+2)
	}
}

func TestSignonServerInfoPagedRD(t *testing.T) {
	us := denseQueueTestStream()
	pairs := serverInfoTestPairs(70, 40)
	serverInfoTestFeed(t, us.qp, "server", pairs)
	header := serverInfoTestValues(us.qp.serverInfo.String())
	first := rdTestViewer(us.qp, 0)
	second := rdTestViewer(us.qp, qtvEzQuakeExtDownload)
	first.wb = mustByteQueue(192*1024, 16*1024)
	second.wb = mustByteQueue(192*1024, 16*1024)
	first.id, second.id = 1, 2
	us.linkedDs = map[dStreamId]*dStream{1: first, 2: second}
	for _, ds := range []*dStream{first, second} {
		if err := us.sendInitialMVDData(ds); err != nil {
			t.Fatalf("start dense signon: %v", err)
		}
	}
	for _, name := range []string{"qtvsoundlist 7", "qtvmodellist 7", "qtvspawn 7"} {
		if err := second.executeClientCommand(name); err != nil {
			t.Fatal(name, err)
		}
	}
	if first.state == dsActive || second.state == dsActive {
		t.Fatal("dense signon should need more than one queue fill")
	}

	// Change a key sent as an update, remove one sent in the string and add one.
	changed, removed := pairs[len(pairs)-1].Key, pairs[0].Key
	serverInfoTestUpdate(t, us.qp, changed, "changed")
	serverInfoTestUpdate(t, us.qp, removed, "")
	serverInfoTestUpdate(t, us.qp, "added", "new")
	correction := serverInfoTestValues(us.qp.serverInfo.String())
	order := append(serverInfoTestKeys(pairs), "added")
	for _, ds := range []*dStream{first, second} {
		wire := drainRDSignon(t, ds)
		w := serverInfoTestScan(t, wire)
		if len(w.full) != 2 {
			t.Fatalf("viewer %d: %d fullserverinfo strings, want 2", ds.id, len(w.full))
		}
		serverInfoTestCheckFull(t, w.full[0], header, order)
		serverInfoTestCheckFull(t, w.full[1], correction, order)
		if w.maxPayload > maxMsgSize {
			t.Fatalf("viewer %d: largest record = %d bytes, want at most %d", ds.id, w.maxPayload, maxMsgSize)
		}
		got, _ := rdTestDecodeSnapshot(t, wire)
		for _, p := range pairs[1:] {
			want := p.Value
			if p.Key == changed {
				want = "changed"
			}
			if v := got.serverInfo.Get(p.Key); v != want {
				t.Fatalf("viewer %d: %s = %q, want %q", ds.id, p.Key, v, want)
			}
		}
		if v, ok := got.serverInfo.GetOK(removed); ok {
			t.Fatalf("viewer %d kept the removed key %s = %q", ds.id, removed, v)
		}
		if v := got.serverInfo.Get("added"); v != "new" {
			t.Fatalf("viewer %d: added = %q, want %q", ds.id, v, "new")
		}
	}
}

func TestSignonServerInfoChain(t *testing.T) {
	q := rdWriterSource(t, false)
	q.extFlagsFTE2 = 0
	// Eleven keys fill the string; *qtv and hostname are set after them.
	var pairs []info.Pair
	for i := range 11 {
		pairs = append(pairs, info.Pair{Key: fmt.Sprintf("k%02d", i), Value: strings.Repeat("v", 41+5*(i/10))})
	}
	serverInfoTestFeed(t, q, "", pairs)
	serverInfoTestUpdate(t, q, "hostname", "server")
	if s, _ := q.serverInfo.Pack(maxFullServerInfo); len(s) != maxFullServerInfo || strings.Contains(s, "hostname") {
		t.Fatalf("keys in arrival order leave room for *qtv or hostname: %q", s)
	}
	viewer := rdTestViewer(q, 0)
	rdTestSignon(t, viewer)
	got, _ := rdTestDecodeSnapshot(t, queueBytes(viewer.wb))
	want := q.serverInfo.Get("hostname")
	if !got.upstreamIsProxy {
		t.Fatal("chained proxy did not find *qtv in the string")
	}
	if host := got.remoteHostName.Load(); host != want {
		t.Fatalf("chained proxy upstream hostname = %q, want %q", host, want)
	}
	if host := got.serverInfo.Get("hostname"); host != want {
		t.Fatalf("chained proxy hostname = %q, want %q", host, want)
	}
}

func TestServerInfoHostNameByUpdate(t *testing.T) {
	long := strings.Repeat("h", 50) // Too long for the rewritten hostname.
	for _, tc := range []struct {
		name     string
		full     string   // The fullserverinfo string of the map.
		updates  []string // Values of hostname updates, in order.
		remote   string
		hostname string
	}{
		{"string without hostname", `\maxclients\8`, []string{"server"}, "server", "unnamed (live: server)"},
		{"second update ignored", `\maxclients\8`, []string{"server", "other"}, "server", "unnamed (live: server)"},
		{"empty update ignored", `\maxclients\8`, []string{"", "server"}, "server", "unnamed (live: server)"},
		{"no update", `\maxclients\8`, nil, "", "unnamed (live: )"},
		{"string with hostname", `\hostname\server`, []string{"other"}, "server", "unnamed (live: server)"},
		{"chained proxy", `\*qtv\1`, []string{"proxy (live: server)"}, "proxy (live: server)", "unnamed (live: server)"},
		{"long hostname in string", `\hostname\` + long, nil, long, long},
		{"long hostname by update", `\maxclients\8`, []string{long}, long, long},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := rdTestProtocol()
			stuff := append([]byte{byte(svc_stufftext)}, "fullserverinfo \""+tc.full+"\"\n\x00"...)
			if err := q.readMessage(stuff, mvdMsgRead, playersMaskAll); err != nil {
				t.Fatal(err)
			}
			for _, v := range tc.updates {
				serverInfoTestUpdate(t, q, "hostname", v)
			}
			if got := q.remoteHostName.Load(); got != tc.remote {
				t.Fatalf("upstream hostname = %q, want %q", got, tc.remote)
			}
			if got := q.serverInfo.Get("hostname"); got != tc.hostname {
				t.Fatalf("hostname = %q, want %q", got, tc.hostname)
			}
		})
	}
}

func TestServerInfoKeysFlush(t *testing.T) {
	for _, n := range []int{0, 1, 100} {
		t.Run(fmt.Sprintf("keys=%d", n), func(t *testing.T) {
			q := rdTestProtocol()
			q.us.mvdHdr = newNetMsgW(make([]byte, 16), false)
			ds := rdTestViewer(q, 0)
			pairs := serverInfoTestPairs(n, 40)
			if err := q.sendServerInfoKeys(ds, pairs); err != nil {
				t.Fatal(err)
			}
			var got []info.Pair
			var sizes, firsts []int // Record payload sizes and the size of each record's first key.
			for data := queueBytes(ds.wb); len(data) > 0; {
				if len(data) < 6 || data[1] != byte(mvdMsgRead) {
					t.Fatalf("record %x is not a dem_read", data[:min(len(data), 6)])
				}
				size := 6 + int(binary.LittleEndian.Uint32(data[2:6]))
				if size > len(data) {
					t.Fatalf("record of %d bytes, only %d left", size, len(data))
				}
				w := serverInfoTestScan(t, data[:size])
				if len(w.updates) == 0 {
					t.Fatalf("record %q holds no svc_serverinfo", data[:size])
				}
				sizes = append(sizes, size-6)
				firsts = append(firsts, 3+len(w.updates[0].Key)+len(w.updates[0].Value))
				got = append(got, w.updates...)
				data = data[size:]
			}
			if !slices.Equal(got, pairs) {
				t.Fatalf("sent keys = %q, want %q", got, pairs)
			}
			for i, size := range sizes {
				if size > maxMsgSize/2 {
					t.Fatalf("record %d = %d bytes, want at most %d", i, size, maxMsgSize/2)
				}
				if i > 0 && sizes[i-1]+firsts[i] <= maxMsgSize/2 {
					t.Fatalf("record %d sent although the next key fitted it", i-1)
				}
			}
		})
	}
}
