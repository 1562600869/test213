package protocol

import (
	"sync"
	"time"
)

type SlidingWindow struct {
	mu          sync.Mutex
	base        uint32
	capacity    uint32
	size        uint32
	acknowledged map[uint32]bool
	sentTime    map[uint32]time.Time
	nextSeqNum  uint32
}

func NewSlidingWindow(capacity uint32) *SlidingWindow {
	return &SlidingWindow{
		base:        0,
		capacity:    capacity,
		size:        0,
		acknowledged: make(map[uint32]bool),
		sentTime:    make(map[uint32]time.Time),
		nextSeqNum:  0,
	}
}

func (w *SlidingWindow) Base() uint32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.base
}

func (w *SlidingWindow) Capacity() uint32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.capacity
}

func (w *SlidingWindow) SetCapacity(capacity uint32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.capacity = capacity
}

func (w *SlidingWindow) Size() uint32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

func (w *SlidingWindow) Available() uint32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.capacity - w.size
}

func (w *SlidingWindow) NextSeqNum() uint32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextSeqNum
}

func (w *SlidingWindow) Add(seqNum uint32) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.size >= w.capacity {
		return false
	}
	if seqNum >= w.base && seqNum < w.base+w.capacity {
		w.acknowledged[seqNum] = false
		w.sentTime[seqNum] = time.Now()
		w.size++
		if seqNum >= w.nextSeqNum {
			w.nextSeqNum = seqNum + 1
		}
		return true
	}
	return false
}

func (w *SlidingWindow) Acknowledge(seqNum uint32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if seqNum >= w.base && seqNum < w.base+w.capacity {
		if !w.acknowledged[seqNum] {
			w.acknowledged[seqNum] = true
			w.shift()
		}
	}
}

func (w *SlidingWindow) shift() {
	for w.acknowledged[w.base] {
		delete(w.acknowledged, w.base)
		delete(w.sentTime, w.base)
		w.size--
		w.base++
	}
}

func (w *SlidingWindow) IsUnacked(seqNum uint32) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return seqNum >= w.base && !w.acknowledged[seqNum]
}

func (w *SlidingWindow) GetUnackedList() []uint32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	var unacked []uint32
	for seq, acked := range w.acknowledged {
		if !acked {
			unacked = append(unacked, seq)
		}
	}
	return unacked
}

func (w *SlidingWindow) GetSentTime(seqNum uint32) (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	t, ok := w.sentTime[seqNum]
	return t, ok
}

func (w *SlidingWindow) ResetSentTime(seqNum uint32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.sentTime[seqNum]; ok {
		w.sentTime[seqNum] = time.Now()
	}
}

func (w *SlidingWindow) Contains(seqNum uint32) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return seqNum >= w.base && seqNum < w.base+w.capacity
}

func (w *SlidingWindow) IsAcked(seqNum uint32) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if seqNum < w.base {
		return true
	}
	return w.acknowledged[seqNum]
}

type RTTEstimator struct {
	mu          sync.Mutex
	srtt        float64
	rttvar      float64
	rto         float64
	alpha       float64
	beta        float64
	initialized bool
}

func NewRTTEstimator() *RTTEstimator {
	return &RTTEstimator{
		srtt:   0,
		rttvar: 0,
		rto:    1.0,
		alpha:  0.125,
		beta:   0.25,
	}
}

func (r *RTTEstimator) UpdateRTT(rttSample float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initialized {
		r.srtt = rttSample
		r.rttvar = rttSample / 2
		r.initialized = true
	} else {
		r.rttvar = (1 - r.beta) * r.rttvar + r.beta * abs(r.srtt - rttSample)
		r.srtt = (1 - r.alpha) * r.srtt + r.alpha * rttSample
	}
	r.rto = r.srtt + 4 * r.rttvar
	if r.rto < 0.1 {
		r.rto = 0.1
	}
	if r.rto > 60 {
		r.rto = 60
	}
}

func (r *RTTEstimator) RTO() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return time.Duration(r.rto * float64(time.Second))
}

func (r *RTTEstimator) SRTT() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return time.Duration(r.srtt * float64(time.Second))
}

func (r *RTTEstimator) RTTVar() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return time.Duration(r.rttvar * float64(time.Second))
}

func abs(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}

type CongestionControl struct {
	mu           sync.Mutex
	cwnd         float64
	ssThresh     float64
	maxCwnd      float64
	duplicateAck uint32
	lastAckSeq   uint32
}

func NewCongestionControl(maxCwnd float64) *CongestionControl {
	return &CongestionControl{
		cwnd:     1.0,
		ssThresh: maxCwnd / 2,
		maxCwnd:  maxCwnd,
	}
}

func (cc *CongestionControl) Cwnd() uint32 {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return uint32(cc.cwnd)
}

func (cc *CongestionControl) OnAck(ackSeq uint32) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if ackSeq <= cc.lastAckSeq {
		cc.duplicateAck++
		if cc.duplicateAck >= 3 {
			cc.ssThresh = cc.cwnd / 2
			if cc.ssThresh < 2 {
				cc.ssThresh = 2
			}
			cc.cwnd = cc.ssThresh + 3
			cc.duplicateAck = 0
		}
	} else {
		cc.duplicateAck = 0
		cc.lastAckSeq = ackSeq
		if cc.cwnd < cc.ssThresh {
			cc.cwnd += 1
		} else {
			cc.cwnd += 1 / cc.cwnd
		}
		if cc.cwnd > cc.maxCwnd {
			cc.cwnd = cc.maxCwnd
		}
	}
}

func (cc *CongestionControl) OnTimeout() {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.ssThresh = cc.cwnd / 2
	if cc.ssThresh < 2 {
		cc.ssThresh = 2
	}
	cc.cwnd = 1
	cc.duplicateAck = 0
}
