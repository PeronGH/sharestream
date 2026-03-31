package sharestream

import (
	"encoding/binary"
	"testing"
)

func TestAnnexBScannerFeedAndFlush(t *testing.T) {
	var scanner annexBScanner

	chunk1 := []byte{0, 0, 0, 1, 0x40, 0x01, 0, 0}
	if got := scanner.feed(chunk1); len(got) != 0 {
		t.Fatalf("feed(chunk1) len = %d, want 0", len(got))
	}

	chunk2 := []byte{0, 1, 0, 0, 0, 1, 0x42, 0x02}
	got := scanner.feed(chunk2)
	if len(got) != 1 {
		t.Fatalf("feed(chunk2) len = %d, want 1", len(got))
	}
	if string(got[0]) != string([]byte{0x40, 0x01}) {
		t.Fatalf("first NAL = %v", got[0])
	}

	flushed := scanner.flush()
	if len(flushed) != 1 || string(flushed[0]) != string([]byte{0x42, 0x02}) {
		t.Fatalf("flush() = %v", flushed)
	}
}

func TestAccessUnitAssemblerPrependsParameterSetsToKeyframes(t *testing.T) {
	var assembler accessUnitAssembler

	units := [][]byte{
		fakeNAL(32, []byte{0x01, 0x02}),
		fakeNAL(33, []byte{0x03, 0x04}),
		fakeNAL(34, []byte{0x05, 0x06}),
		fakeVCLNAL(19, true, []byte{0x07, 0x08}),
	}

	rawUnits, err := assembler.pushNALUnits(units)
	if err != nil {
		t.Fatalf("pushNALUnits() error = %v", err)
	}
	if len(rawUnits) != 0 {
		t.Fatalf("pushNALUnits() len = %d, want 0 before flush", len(rawUnits))
	}

	rawUnits, err = assembler.flush()
	if err != nil {
		t.Fatalf("flush() error = %v", err)
	}
	if len(rawUnits) != 1 {
		t.Fatalf("flush() len = %d, want 1", len(rawUnits))
	}
	if !rawUnits[0].key {
		t.Fatalf("flush() key = false, want true")
	}

	payload := rawUnits[0].data
	want := packAnnexB([][]byte{
		fakeNAL(32, []byte{0x01, 0x02}),
		fakeNAL(33, []byte{0x03, 0x04}),
		fakeNAL(34, []byte{0x05, 0x06}),
		fakeVCLNAL(19, true, []byte{0x07, 0x08}),
	})
	if string(payload) != string(want) {
		t.Fatalf("access unit payload mismatch: got %v want %v", payload, want)
	}
}

func TestEncodeAccessUnitMessage(t *testing.T) {
	message := encodeAccessUnitMessage(accessUnit{
		data:      []byte{1, 2, 3},
		timestamp: 42,
		key:       true,
	})

	if message[0] != auFlagKeyFrame {
		t.Fatalf("flags = %d, want keyframe flag", message[0])
	}
	if got := binary.BigEndian.Uint64(message[1:9]); got != 42 {
		t.Fatalf("timestamp = %d, want 42", got)
	}
	if string(message[9:]) != string([]byte{1, 2, 3}) {
		t.Fatalf("payload = %v", message[9:])
	}
}

func fakeNAL(nalType byte, payload []byte) []byte {
	nal := []byte{nalType << 1, 0x01}
	nal = append(nal, payload...)
	return nal
}

func fakeVCLNAL(nalType byte, firstSlice bool, payload []byte) []byte {
	header := byte(0)
	if firstSlice {
		header = 0x80
	}

	nal := []byte{nalType << 1, 0x01, header}
	nal = append(nal, payload...)
	return nal
}
