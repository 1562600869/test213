package protocol

import (
	"testing"
	"time"
)

func TestSlidingWindowAddAndAck(t *testing.T) {
	w := NewSlidingWindow(8)

	for i := uint32(0); i < 5; i++ {
		if !w.Add(i) {
			t.Errorf("Failed to add seq %d", i)
		}
	}

	if w.Size() != 5 {
		t.Errorf("Expected size 5, got %d", w.Size())
	}

	for i := uint32(0); i < 3; i++ {
		w.Acknowledge(i)
	}

	if w.Base() != 3 {
		t.Errorf("Expected base 3, got %d", w.Base())
	}

	if w.Size() != 2 {
		t.Errorf("Expected size 2, got %d", w.Size())
	}
}

func TestSlidingWindowFull(t *testing.T) {
	w := NewSlidingWindow(4)

	for i := uint32(0); i < 4; i++ {
		if !w.Add(i) {
			t.Errorf("Failed to add seq %d", i)
		}
	}

	if w.Add(4) {
		t.Error("Should not be able to add to full window")
	}

	w.Acknowledge(0)

	if !w.Add(4) {
		t.Error("Should be able to add after ack")
	}
}

func TestSlidingWindowContains(t *testing.T) {
	w := NewSlidingWindow(4)
	w.Add(1)
	w.Add(2)

	if !w.Contains(1) {
		t.Error("Should contain seq 1")
	}

	if w.Contains(10) {
		t.Error("Should not contain seq 10")
	}
}

func TestRTTEstimator(t *testing.T) {
	rtt := NewRTTEstimator()

	rtt.UpdateRTT(0.1)
	rtt.UpdateRTT(0.12)
	rtt.UpdateRTT(0.09)

	srtt := rtt.SRTT()
	if srtt <= 0 {
		t.Error("SRTT should be positive")
	}

	rto := rtt.RTO()
	if rto <= 0 {
		t.Error("RTO should be positive")
	}
}

func TestCongestionControlSlowStart(t *testing.T) {
	cc := NewCongestionControl(32)

	for i := uint32(0); i < 10; i++ {
		cc.OnAck(i)
	}

	cwnd := cc.Cwnd()
	if cwnd < 10 {
		t.Errorf("Expected cwnd >= 10 during slow start, got %d", cwnd)
	}
}

func TestReceiverBufferAddAndRead(t *testing.T) {
	rb := NewReceiverBuffer(8)

	rb.Add(2, []byte("data2"))
	rb.Add(0, []byte("data0"))
	rb.Add(1, []byte("data1"))

	data := rb.ReadAvailable()
	if len(data) != 3 {
		t.Errorf("Expected 3 available packets, got %d", len(data))
	}

	if rb.NextExpected() != 3 {
		t.Errorf("Expected next expected 3, got %d", rb.NextExpected())
	}
}

func TestReceiverBufferOutOfOrder(t *testing.T) {
	rb := NewReceiverBuffer(8)

	rb.Add(1, []byte("data1"))
	rb.Add(2, []byte("data2"))

	data := rb.ReadAvailable()
	if len(data) != 0 {
		t.Errorf("Expected 0 available before seq 0, got %d", len(data))
	}

	rb.Add(0, []byte("data0"))

	data = rb.ReadAvailable()
	if len(data) != 3 {
		t.Errorf("Expected 3 available after adding seq 0, got %d", len(data))
	}
}

func TestReceiverBufferSACKBlocks(t *testing.T) {
	rb := NewReceiverBuffer(8)

	rb.Add(1, []byte("data1"))
	rb.Add(3, []byte("data3"))

	sack := rb.GetSACKBlocks()
	if len(sack) != 2 {
		t.Errorf("Expected 2 SACK blocks, got %d", len(sack))
	}
}

func TestReceiverBufferWindowSize(t *testing.T) {
	rb := NewReceiverBuffer(8)

	if rb.WindowSize() != 8 {
		t.Errorf("Expected window size 8, got %d", rb.WindowSize())
	}

	rb.Add(0, []byte("data0"))
	rb.Add(1, []byte("data1"))

	if rb.WindowSize() != 6 {
		t.Errorf("Expected window size 6 after adding 2 packets, got %d", rb.WindowSize())
	}
}

func TestTransferStats(t *testing.T) {
	stats := NewTransferStats()
	stats.Start()

	time.Sleep(10 * time.Millisecond)

	stats.AddBytes(1024)
	stats.AddPacket()
	stats.AddPacket()
	stats.AddRetransmission()
	stats.AddRTTSample(50 * time.Millisecond)

	stats.Stop()

	if stats.TotalBytes() != 1024 {
		t.Errorf("Expected 1024 bytes, got %d", stats.TotalBytes())
	}

	if stats.TotalPackets() != 2 {
		t.Errorf("Expected 2 packets, got %d", stats.TotalPackets())
	}

	if stats.Retransmitted() != 1 {
		t.Errorf("Expected 1 retransmission, got %d", stats.Retransmitted())
	}

	if stats.RetransmissionRate() != 0.5 {
		t.Errorf("Expected retransmission rate 0.5, got %f", stats.RetransmissionRate())
	}

	if stats.AverageRTT() <= 0 {
		t.Error("Average RTT should be positive")
	}
}
