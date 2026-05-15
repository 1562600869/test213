package protocol

import (
	"testing"
)

func TestDataFrameMarshalUnmarshal(t *testing.T) {
	original := NewDataFrame(42, []byte("Hello, UDP!"))
	data := original.Marshal()

	parsed, err := ParseFrame(data)
	if err != nil {
		t.Fatalf("Failed to parse frame: %v", err)
	}

	df, ok := parsed.(*DataFrame)
	if !ok {
		t.Fatal("Parsed frame is not a DataFrame")
	}

	if df.Seq() != original.Seq() {
		t.Errorf("Expected seq %d, got %d", original.Seq(), df.Seq())
	}

	if string(df.Payload()) != string(original.Payload()) {
		t.Errorf("Expected payload %q, got %q", original.Payload(), df.Payload())
	}
}

func TestACKFrameMarshalUnmarshal(t *testing.T) {
	sackBlocks := []uint32{1, 3, 5}
	original := NewACKFrame(100, 16, sackBlocks)
	data := original.Marshal()

	parsed, err := ParseFrame(data)
	if err != nil {
		t.Fatalf("Failed to parse frame: %v", err)
	}

	af, ok := parsed.(*ACKFrame)
	if !ok {
		t.Fatal("Parsed frame is not an ACKFrame")
	}

	if af.Seq() != original.Seq() {
		t.Errorf("Expected seq %d, got %d", original.Seq(), af.Seq())
	}

	if af.WindowSize() != original.WindowSize() {
		t.Errorf("Expected window size %d, got %d", original.WindowSize(), af.WindowSize())
	}

	if len(af.SACKBlocks()) != len(sackBlocks) {
		t.Errorf("Expected %d SACK blocks, got %d", len(sackBlocks), len(af.SACKBlocks()))
	}

	for i, block := range af.SACKBlocks() {
		if block != sackBlocks[i] {
			t.Errorf("Expected SACK block %d at index %d, got %d", sackBlocks[i], i, block)
		}
	}
}

func TestMETAFrameMarshalUnmarshal(t *testing.T) {
	original := NewMETAFrame(0, "testfile.txt", 12345)
	data := original.Marshal()

	parsed, err := ParseFrame(data)
	if err != nil {
		t.Fatalf("Failed to parse frame: %v", err)
	}

	mf, ok := parsed.(*METAFrame)
	if !ok {
		t.Fatal("Parsed frame is not a METAFrame")
	}

	if mf.Seq() != original.Seq() {
		t.Errorf("Expected seq %d, got %d", original.Seq(), mf.Seq())
	}

	if mf.Name() != original.Name() {
		t.Errorf("Expected name %q, got %q", original.Name(), mf.Name())
	}

	if mf.Size() != original.Size() {
		t.Errorf("Expected size %d, got %d", original.Size(), mf.Size())
	}
}

func TestFINFrameMarshalUnmarshal(t *testing.T) {
	original := NewFINFrame(999)
	data := original.Marshal()

	parsed, err := ParseFrame(data)
	if err != nil {
		t.Fatalf("Failed to parse frame: %v", err)
	}

	ff, ok := parsed.(*FINFrame)
	if !ok {
		t.Fatal("Parsed frame is not a FINFrame")
	}

	if ff.Seq() != original.Seq() {
		t.Errorf("Expected seq %d, got %d", original.Seq(), ff.Seq())
	}
}

func TestERRORFrameMarshalUnmarshal(t *testing.T) {
	original := NewERRORFrame(500, "Connection error")
	data := original.Marshal()

	parsed, err := ParseFrame(data)
	if err != nil {
		t.Fatalf("Failed to parse frame: %v", err)
	}

	ef, ok := parsed.(*ERRORFrame)
	if !ok {
		t.Fatal("Parsed frame is not an ERRORFrame")
	}

	if ef.Seq() != original.Seq() {
		t.Errorf("Expected seq %d, got %d", original.Seq(), ef.Seq())
	}

	if ef.Message() != original.Message() {
		t.Errorf("Expected message %q, got %q", original.Message(), ef.Message())
	}
}

func TestInvalidFrame(t *testing.T) {
	_, err := ParseFrame([]byte{0xFF})
	if err == nil {
		t.Error("Expected error for invalid frame type")
	}

	_, err = ParseFrame([]byte{})
	if err == nil {
		t.Error("Expected error for empty frame")
	}
}

func TestFrameTooSmall(t *testing.T) {
	smallData := []byte{FrameTypeDATA, 0x00, 0x02, 0x00}
	_, err := ParseFrame(smallData)
	if err == nil {
		t.Error("Expected error for too small frame")
	}
}
