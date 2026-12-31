package qtv

import (
	"bytes"
	"testing"
)

func TestLegacySignonModelWidths(t *testing.T) {
	q := rdTestProtocol()
	q.extFlagsFTE2 = 0
	q.extFlagsFTE1 = ftePextModelDbl | ftePextSpawnStatic2
	// With MODELDBL alone the model takes two bytes. Combined with
	// U_MODEL it takes one byte plus the implicit high bit.
	for _, tc := range []struct {
		model uint16
		wire  []byte
	}{
		{255, []byte{uModel, 255}},
		{256, []byte{uFteEvenMore | uModel, uFteModelDbl, 0}},
		{511, []byte{uFteEvenMore | uModel, uFteModelDbl, 255}},
		{512, []byte{uFteEvenMore, uFteModelDbl, 0, 2}},
		{513, []byte{uFteEvenMore, uFteModelDbl, 1, 2}},
	} {
		s := nullEntityState
		s.modelIndex = tc.model
		q.spawnStatic[0], q.spawnStatic[1] = s, s
		q.spawnStaticCount = 2
		q.baseLine[33] = s
		m := q.w.Clear()
		q.putStaticEntities(m, 0, 768, 0)
		q.putBaseLines(m, 0, 768, 0)
		// Both statics append. Only the baseline has a persistent number.
		static := append([]byte{byte(svc_fte_spawnstatic2), 0, uMoreBits >> 8}, tc.wire...)
		want := bytes.Repeat(static, 2)
		want = append(want, byte(svc_fte_spawnbaseline2), 33, uMoreBits>>8)
		want = append(want, tc.wire...)
		if !bytes.Equal(m.Bytes(), want) {
			t.Errorf("model %d: got % x, want % x", tc.model, m.Bytes(), want)
		}
	}
}

func TestLegacySignonEntityBits(t *testing.T) {
	q := rdTestProtocol()
	q.extFlagsFTE2 = 0
	q.us.mvdHdr = newNetMsgW(make([]byte, 16), false)
	for _, tc := range []struct {
		mask uint32
		id   uint16
		high byte
	}{
		{ftePextEntityDbl, 512, uFteEntityDbl},
		{ftePextEntityDbl, 1023, uFteEntityDbl},
		{ftePextEntityDbl2, 1024, uFteEntityDbl2},
		{ftePextEntityDbl2, 1535, uFteEntityDbl2},
		{ftePextEntityDbl | ftePextEntityDbl2, 2047, uFteEntityDbl | uFteEntityDbl2},
	} {
		q.extFlagsFTE1 = tc.mask | ftePextSpawnStatic2
		raw := []byte{byte(svc_packetentities), byte(tc.id), byte(tc.id>>8)&1 | uMoreBits>>8, uFteEvenMore | uModel, tc.high, 9, 0, 0}
		if err := q.readMessage(raw, mvdMsgAll, playersMaskAll); err != nil {
			t.Fatal(err)
		}
		v := rdTestViewer(q, 0)
		if err := q.sendEnts(v); err != nil {
			t.Fatal(err)
		}
		if got, want := queueBytes(v.wb), rdTestMVD(raw); !bytes.Equal(got, want) {
			t.Errorf("ID %d: got % x, want % x", tc.id, got, want)
		}
	}
}

// Compare the actual bytes. Decoding the generated signon with the same
// zero-initialized reference on both sides would mask a lost explicit zero.
func TestLegacySignonAppearance(t *testing.T) {
	q := rdTestProtocol()
	q.us.mvdHdr = newNetMsgW(make([]byte, 16), false)
	mask := ftePextSpawnStatic2 | ftePextTrans | ftePextColourmod
	for _, a := range []byte{0, 1, 127, 253, 254, 255} {
		if err := q.readMessage(rdTestServerData(mask, 0, 0), mvdMsgAll, playersMaskAll); err != nil {
			t.Fatal(err)
		}
		// Explicit black and alpha. The first packet has no baseline for 34.
		body := []byte{uModel | uFteEvenMore, uFteYetMore | uFteTrans, uFteColourMod >> 8, 7, a, 0, 0, 0}
		static := append([]byte{byte(svc_fte_spawnstatic2), 0, uMoreBits >> 8}, body...)
		base := append([]byte{byte(svc_fte_spawnbaseline2), 33, uMoreBits >> 8}, body...)
		packet := append([]byte{byte(svc_packetentities), 34, uMoreBits >> 8}, body...)
		packet = append(packet, 0, 0)
		for _, msg := range [][]byte{static, base, packet} {
			if err := q.readMessage(msg, mvdMsgAll, playersMaskAll); err != nil {
				t.Fatal(err)
			}
		}
		if a == 255 {
			// Material default is implicit. Black must still be sent.
			body = []byte{uModel | uFteEvenMore, uFteYetMore, uFteColourMod >> 8, 7, 0, 0, 0}
		}
		m := q.w.Clear()
		q.putStaticEntities(m, 0, 768, 0)
		q.putBaseLines(m, 0, 768, 0)
		want := append(static[:3:3], body...)
		want = append(want, base[:3]...)
		want = append(want, body...)
		if !bytes.Equal(m.Bytes(), want) {
			t.Fatalf("alpha %d spawns = % x, want % x", a, m.Bytes(), want)
		}
		ds := rdTestViewer(q, 0)
		if err := q.sendEnts(ds); err != nil {
			t.Fatal(err)
		}
		want = append(packet[:3:3], body...)
		want = append(want, 0, 0)
		if got := queueBytes(ds.wb); !bytes.Equal(got, rdTestMVD(want)) {
			t.Fatalf("alpha %d packet = % x, want % x", a, got, rdTestMVD(want))
		}
	}
}

func TestLegacySignonPlainDefaults(t *testing.T) {
	q := rdTestProtocol()
	q.extFlagsFTE2 = 0
	q.extFlagsFTE1 = ftePextSpawnStatic2 | ftePextTrans | ftePextColourmod
	plain := append([]byte{9}, make([]byte, 12)...)
	for _, msg := range [][]byte{
		append([]byte{byte(svc_spawnstatic)}, plain...),
		append([]byte{byte(svc_spawnbaseline), 33, 0}, plain...),
	} {
		if err := q.readMessage(msg, mvdMsgAll, playersMaskAll); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []entityState{q.spawnStatic[0], q.baseLine[33], q.baseLine[34]} {
		if s.trans != 255 || s.colourmod != [3]byte{32, 32, 32} {
			t.Errorf("unexpected default alpha %d, colour %v", s.trans, s.colourmod)
		}
	}
}
