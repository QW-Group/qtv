package qtv

import (
	"bytes"
	"testing"
)

func TestMapResetClearsRemoteHostNameConcurrently(t *testing.T) {
	us, _ := bufferingTestStream(t, 0, false)
	us.linkedDs = nil
	us.qp.remoteHostName.Store("previous source name")

	// SOURCELIST reads the hostname without taking the upstream mutex.
	readDone := make(chan struct{})
	go func() {
		us.qp.remoteHostName.Load()
		close(readDone)
	}()
	err := us.setState(usParsingConnection)
	<-readDone
	if err != nil {
		t.Fatal(err)
	}
	if got := us.qp.remoteHostName.Load(); got != "" {
		t.Fatalf("map reset retained upstream hostname %q", got)
	}
}

func TestLegacySignonAfterRepeatedFullSnapshot(t *testing.T) {
	q := newQProtocol(&uStream{mvdHdr: newNetMsgW(make([]byte, 16), false)})
	q.baseLine[33].origin[0] = 1

	// The second full snapshot returns 33 to baseline and omits 34.
	first := []byte{byte(svc_packetentities), 33, uOrigin1 >> 8, 16, 0, 34, 0, 0, 0}
	second := []byte{byte(svc_packetentities), 33, 0, 0, 0}
	emptyDelta := []byte{byte(svc_deltapacketentities), 2, 0, 0}
	for _, msg := range [][]byte{first, second, emptyDelta} {
		if err := q.readMessage(msg, mvdMsgAll, playersMaskAll); err != nil {
			t.Fatal(err)
		}
	}

	viewer := rdTestViewer(q, 0)
	if err := q.sendEnts(viewer); err != nil {
		t.Fatal(err)
	}
	if got, want := queueBytes(viewer.wb), rdTestMVD(second); !bytes.Equal(got, want) {
		t.Fatalf("signon entities = % x, want % x", got, want)
	}
}

func TestLegacySignonWithEntityOnlyFloats(t *testing.T) {
	q := rdTestProtocol()
	q.us.mvdHdr = newNetMsgW(make([]byte, 16), false)
	serverData := rdTestServerData(0, 0, mvdPext1FloatCoords)

	// X=12.5 can silently decode as zero if the high half is read as a removal.
	full := []byte{byte(svc_packetentities), 33, uOrigin1 >> 8, 0, 0, 0x48, 0x41, 0, 0}
	// Y=-2.5, yaw=90 (still one byte), Z=3.75.
	delta := []byte{byte(svc_deltapacketentities), 1, 33, (uOrigin2 | uAngle2 | uOrigin3) >> 8,
		0, 0, 0x20, 0xc0, 64, 0, 0, 0x70, 0x40, 0, 0}
	for _, msg := range [][]byte{serverData, full, delta} {
		if err := q.readMessage(msg, mvdMsgAll, playersMaskAll); err != nil {
			t.Fatal(err)
		}
	}

	viewer := rdTestViewer(q, 0)
	if err := q.sendEnts(viewer); err != nil {
		t.Fatal(err)
	}
	want := rdTestMVD([]byte{byte(svc_packetentities), 33, (uOrigin1 | uOrigin2 | uAngle2 | uOrigin3) >> 8,
		0, 0, 0x48, 0x41, 0, 0, 0x20, 0xc0, 64, 0, 0, 0x70, 0x40, 0, 0})
	if got := queueBytes(viewer.wb); !bytes.Equal(got, want) {
		t.Fatalf("signon entities = % x, want % x", got, want)
	}
}

func TestLegacySpawnWithEntityOnlyFloats(t *testing.T) {
	q := rdTestProtocol()
	serverData := rdTestServerData(ftePextSpawnStatic2, 0, mvdPext1FloatCoords)
	// Extended spawns use entity deltas. A plain baseline still uses short coordinates.
	spawns := []byte{
		byte(svc_fte_spawnbaseline2), 33, (uMoreBits | uOrigin1) >> 8, uModel, 4, 0, 0, 0xa0, 0x3f,
		byte(svc_fte_spawnstatic2), 1, (uMoreBits | uOrigin1) >> 8, uModel, 5, 0, 0, 0xa0, 0x3f,
		byte(svc_spawnbaseline), 34, 0, 6, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0, 0,
	}
	for _, msg := range [][]byte{serverData, spawns} {
		if err := q.readMessage(msg, mvdMsgAll, playersMaskAll); err != nil {
			t.Fatal(err)
		}
	}
	if q.baseLine[33].origin[0] != 1.25 || q.spawnStatic[0].origin[0] != 1.25 || q.baseLine[34].origin[0] != 1.25 {
		t.Fatal("wrong coordinate width in spawn messages")
	}

	// Signon upgrades the ordinary baseline to a delta and appends the static.
	msg := q.w.Clear()
	q.putBaseLines(msg, 0, 768, 0)
	q.putStaticEntities(msg, 0, 768, 0)
	want := []byte{
		byte(svc_fte_spawnbaseline2), 33, (uMoreBits | uOrigin1) >> 8, uModel, 4, 0, 0, 0xa0, 0x3f,
		byte(svc_fte_spawnbaseline2), 34, (uMoreBits | uOrigin1) >> 8, uModel, 6, 0, 0, 0xa0, 0x3f,
		byte(svc_fte_spawnstatic2), 0, (uMoreBits | uOrigin1) >> 8, uModel, 5, 0, 0, 0xa0, 0x3f,
	}
	if !bytes.Equal(msg.Bytes(), want) {
		t.Fatalf("signon spawns = % x, want % x", msg.Bytes(), want)
	}
}

func TestGeneratedMapSignon(t *testing.T) {
	for _, tc := range []struct {
		name       string
		extensions uint32
		resetFirst bool
	}{
		{"legacy", 0, false},
		{"RD/skins-first", ftePext2ReplacementDeltas, false},
		{"RD/reset-first", ftePext2ReplacementDeltas, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := rdWriterSource(t, false)
			us := q.us
			us.rb = mustByteQueue(4096, 64)
			us.wb = mustByteQueue(4096, 64)
			viewer := rdTestViewer(q, 0)
			(&dStreamStorage{}).regVars(us.qtv)
			viewer.wb = mustByteQueue(us.qtv.qvs.Get("dstream_write_buf_size").Int, 16*1024)
			rdTestSignon(t, viewer)
			us.linkedDs = map[dStreamId]*dStream{viewer.id: viewer}
			if err := viewer.wb.Discard(viewer.wb.Length()); err != nil {
				t.Fatal(err)
			}

			feed := func(record []byte) {
				t.Helper()
				if _, err := us.rb.WriteFull(record); err != nil {
					t.Fatal(err)
				}
				if err := us.parseMVD(); err != nil {
					t.Fatal(err)
				}
			}
			rd := tc.extensions != 0
			feed(rdTestMVD(rdTestServerData(0, tc.extensions, 0)))
			if viewer.state != dsNeedInitialData || viewer.wb.Length() != 0 {
				t.Fatalf("new serverdata reached viewer before signon was ready, state=%v", viewer.state)
			}
			feed(rdTestMVD([]byte{byte(svc_cdtrack), 4}))
			ready := rdTestMVD(append([]byte{byte(svc_stufftext)}, "skins\n\x00"...))
			if rd {
				reset := rdTestMVD(append([]byte{byte(svc_fte_updateentities)}, rdTestFrame([]byte{0, 128})...))
				if tc.resetFirst {
					feed(reset)
				} else {
					feed(ready)
					ready = reset
				}
				if viewer.state != dsNeedInitialData || viewer.wb.Length() != 0 {
					t.Fatal("RD signon was sent before both skins and the first world reset")
				}
			}
			live := rdTestMVD(append([]byte{byte(svc_print), byte(printHigh)}, "Match started\n\x00"...))
			feed(append(ready, live...))
			if viewer.state != dsActive || viewer.isCanceled() {
				t.Fatalf("viewer did not resume on the same connection, state=%v", viewer.state)
			}
			wire := queueBytes(viewer.wb)
			got, chunks := rdTestDecodeSnapshot(t, wire)
			if got.mapName != "map" || got.usesRD() != rd || !got.hasCDTrack || got.cdTrack != 4 {
				t.Fatalf("wrong generated signon: map=%q RD=%t track=%d (present=%t)", got.mapName, got.usesRD(), got.cdTrack, got.hasCDTrack)
			}
			if !bytes.HasSuffix(wire, live) || bytes.Count(wire, live) != 1 {
				t.Fatal("first live record in the same parse pass must follow signon exactly once")
			}
			if rd && (chunks != 1 || bytes.Count(wire, []byte("skins\n\x00")) != 1) {
				t.Fatal("RD viewer received the signon boundary record twice")
			}
		})
	}
}
