package qtv

import (
	"bytes"
	"testing"
)

func TestMVDReadAfterLocalPOV(t *testing.T) {
	for _, tc := range []struct {
		name           string
		route, payload []byte
	}{
		{"stats", []byte{5 | 31<<3}, []byte{byte(svc_updatestat), 0, 93}},
		{"single", []byte{4 | 7<<3}, []byte{byte(svc_nop)}},
		{"multiple", []byte{3, 2, 0, 0, 128}, []byte{byte(svc_nop)}},
		{"hidden", []byte{3, 0, 0, 0, 0}, []byte{255, 255, 255, 255}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			us, leader := bufferingTestStream(t, 0, true)
			us.mvdHdr = newNetMsgW(make([]byte, 16), false)
			leader.linkedUs = us
			us.qp.players[3].userId = 12
			follower := &dStream{id: 2, state: dsActive, linkedUs: us, followId: leader.id, wb: mustByteQueue(4096, 16)}
			us.linkedDs[follower.id] = follower
			feed := func(record []byte) {
				t.Helper()
				if _, err := us.rb.WriteFull(record); err != nil {
					t.Fatal(err)
				}
				if err := us.parseMVD(); err != nil {
					t.Fatal(err)
				}
			}

			// Even an empty record sets the route for the next dem_read.
			first := append([]byte{0}, tc.route...)
			first = append(first, 0, 0, 0, 0)
			feed(first)
			us.mu.Lock()
			err := leader.executeClientCommand("ptrack 3")
			us.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(queueBytes(leader.wb), first) || !bytes.Contains(queueBytes(follower.wb), []byte("track 12\n")) {
				t.Fatal("expected a local POV change only for the follower")
			}
			for _, ds := range us.linkedDs {
				if err := ds.wb.Discard(ds.wb.Length()); err != nil {
					t.Fatal(err)
				}
			}
			read := bufferingTestRecord(1, tc.payload)
			read[0] = 17
			feed(read)
			want := append([]byte{17}, tc.route...)
			want = append(want, read[2:]...)
			for _, ds := range us.linkedDs {
				if got := queueBytes(ds.wb); !bytes.Equal(got, want) {
					t.Errorf("viewer %d got %x, want final record %x", ds.id, got, want)
				}
			}
		})
	}
}

func TestMVDUserListDoesNotInheritPlayer(t *testing.T) {
	us, ds := bufferingTestStream(t, 0, false)
	us.mvdHdr = newNetMsgW(make([]byte, 16), false)
	us.wb = mustByteQueue(4096, 16)
	ds.linkedUs = us
	ds.qtvEzQuakeExt = qtvEzQuakeExtQtvUserList
	ds.wb = mustByteQueue(32768, 4096)
	private := bufferingTestRecord(4|31<<3, []byte{byte(svc_smallkick)})
	if _, err := us.rb.WriteFull(private); err != nil {
		t.Fatal(err)
	}
	if err := us.parseMVD(); err != nil {
		t.Fatal(err)
	}
	us.mu.Lock()
	defer us.mu.Unlock()
	if err := ds.executeClientCommand("setinfo name changed"); err != nil {
		t.Fatal(err)
	}
	if err := ds.sendInitialUserList(); err != nil {
		t.Fatal(err)
	}
	wire := queueBytes(ds.wb)
	if !bytes.HasPrefix(wire, private) {
		t.Fatal("missing private record before the user list")
	}
	wire = wire[len(private):]
	for _, update := range []string{"change", "initial"} {
		cur := byteViewOf(wire).cursor(0)
		h, status := inspectMVDRecord(&cur, false)
		if status != mvdRecordComplete || h.kind != mvdMsgAll || !bytes.Contains(h.quakePayload(wire, false), []byte("//qul ")) {
			t.Fatalf("%s user list must be broadcast: %x", update, wire)
		}
		wire = wire[h.size:]
	}
}
