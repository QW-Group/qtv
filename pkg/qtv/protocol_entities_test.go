package qtv

import (
	"bytes"
	"testing"
)

// A full svc_packetentities replaces the entity table and decodes from baselines.
func TestFullEntityFrameReplacesTable(t *testing.T) {
	ds := soundTestDownstream(4096, 0)
	qp := ds.linkedUs.qp
	ds.linkedUs.mu.Lock()
	defer ds.linkedUs.mu.Unlock()

	const (
		baseline = byte(svc_spawnbaseline)
		full     = byte(svc_packetentities)
		delta    = byte(svc_deltapacketentities)
	)

	read := func(wire ...byte) {
		t.Helper()
		if err := qp.readMessage(wire, mvdMsgRead, playersMaskAll); err != nil {
			t.Fatal(err)
		}
	}
	// expect checks the entity message a joining viewer would get.
	expect := func(step string, want ...byte) {
		t.Helper()
		ds.wb = mustByteQueue(4096, 16*1024)
		if err := qp.sendEnts(ds); err != nil {
			t.Fatal(err)
		}
		// Skip time, type and size.
		if got := queueBytes(ds.wb)[6:]; !bytes.Equal(got, want) {
			t.Fatalf("%s: join frame % x, want % x", step, got, want)
		}
	}

	// Baselines for entities 5, 7 and 9: model 1, frame 0.
	for _, num := range []byte{5, 7, 9} {
		read(append([]byte{baseline, num, 0, 1, 0, 0, 0}, make([]byte, 9)...)...)
	}
	// High byte flags: 0x20 is U_FRAME, 0x40 is U_REMOVE.
	read(delta, 0, 5, 0x20, 1, 7, 0x20, 2, 9, 0x20, 3, 0, 0)
	expect("delta add", full, 5, 0x20, 1, 7, 0x20, 2, 9, 0x20, 3, 0, 0)

	read(delta, 0, 9, 0x40, 0, 0)
	expect("delta remove", full, 5, 0x20, 1, 7, 0x20, 2, 0, 0)

	// Full frame with only entity 5 at its baseline: 7 goes, 5 loses frame 1.
	read(full, 5, 0, 0, 0)
	expect("full frame", full, 5, 0, 0, 0)

	// Deltas still apply after a full frame.
	read(delta, 0, 9, 0x20, 3, 0, 0)
	expect("delta after full", full, 5, 0, 9, 0x20, 3, 0, 0)
	read(delta, 0, 5, 0x40, 0, 0)
	expect("remove after full", full, 9, 0x20, 3, 0, 0)

	// An empty full frame clears everything.
	read(full, 0, 0)
	expect("empty full frame", full, 0, 0)
}
