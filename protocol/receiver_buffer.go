package protocol

import (
	"sync"
	"time"
)

type ReceiverBuffer struct {
	mu       sync.Mutex
	base     uint32
	capacity uint32
	buffer   map[uint32][]byte
	nextSeq  uint32
}

func NewReceiverBuffer(capacity uint32) *ReceiverBuffer {
	return &ReceiverBuffer{
		base:     0,
		capacity: capacity,
		buffer:   make(map[uint32][]byte),
		nextSeq:  0,
	}
}

func (rb *ReceiverBuffer) Add(seqNum uint32, data []byte) bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if seqNum >= rb.base && seqNum < rb.base+rb.capacity {
		if _, exists := rb.buffer[seqNum]; !exists {
			rb.buffer[seqNum] = data
		}
		return true
	}
	return false
}

func (rb *ReceiverBuffer) ReadAvailable() [][]byte {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	var result [][]byte
	for {
		if data, ok := rb.buffer[rb.nextSeq]; ok {
			result = append(result, data)
			delete(rb.buffer, rb.nextSeq)
			rb.nextSeq++
		} else {
			break
		}
	}
	rb.base = rb.nextSeq
	return result
}

func (rb *ReceiverBuffer) NextExpected() uint32 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.nextSeq
}

func (rb *ReceiverBuffer) GetSACKBlocks() []uint32 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	var blocks []uint32
	for seq := rb.nextSeq + 1; seq < rb.base+rb.capacity; seq++ {
		if _, ok := rb.buffer[seq]; ok {
			blocks = append(blocks, seq)
		}
	}
	return blocks
}

func (rb *ReceiverBuffer) WindowSize() uint16 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	used := uint32(len(rb.buffer))
	if used > rb.capacity {
		return 0
	}
	return uint16(rb.capacity - used)
}

func (rb *ReceiverBuffer) SetCapacity(capacity uint32) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.capacity = capacity
}

func (rb *ReceiverBuffer) Capacity() uint32 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.capacity
}

type TransferStats struct {
	mu               sync.Mutex
	totalBytes       int64
	totalPackets     uint32
	retransmitted    uint32
	ackCount         uint32
	startTime        time.Time
	endTime          time.Time
	rttSamples       []float64
}

func NewTransferStats() *TransferStats {
	return &TransferStats{
		rttSamples: make([]float64, 0),
	}
}

func (s *TransferStats) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startTime = time.Now()
}

func (s *TransferStats) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endTime = time.Now()
}

func (s *TransferStats) AddBytes(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalBytes += n
}

func (s *TransferStats) AddPacket() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalPackets++
}

func (s *TransferStats) AddRetransmission() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retransmitted++
}

func (s *TransferStats) AddAck() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ackCount++
}

func (s *TransferStats) AddRTTSample(rtt time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rttSamples = append(s.rttSamples, float64(rtt))
}

func (s *TransferStats) Throughput() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	duration := s.endTime.Sub(s.startTime).Seconds()
	if duration <= 0 {
		return 0
	}
	return float64(s.totalBytes) / duration
}

func (s *TransferStats) RetransmissionRate() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.totalPackets == 0 {
		return 0
	}
	return float64(s.retransmitted) / float64(s.totalPackets)
}

func (s *TransferStats) AverageRTT() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.rttSamples) == 0 {
		return 0
	}
	var sum float64
	for _, rtt := range s.rttSamples {
		sum += rtt
	}
	return time.Duration(sum / float64(len(s.rttSamples)))
}

func (s *TransferStats) TotalBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalBytes
}

func (s *TransferStats) TotalPackets() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalPackets
}

func (s *TransferStats) Retransmitted() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retransmitted
}

func (s *TransferStats) Duration() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.endTime.Sub(s.startTime)
}
