package transfer

import (
	"net"
	"os"
	"path/filepath"
	"sort"
	"time"
	"udp-file-transfer/protocol"
)

type Sender struct {
	conn           *net.UDPConn
	addr           *net.UDPAddr
	window         *protocol.SlidingWindow
	rttEstimator   *protocol.RTTEstimator
	congestionCtrl *protocol.CongestionControl
	stats          *protocol.TransferStats
	windowSize     uint32
	done           chan struct{}
	ackChan        chan struct{}
	packetBuffer   map[uint32][]byte
}

func NewSender(addr string, windowSize uint32) (*Sender, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.DialUDP("udp", nil, udpAddr)
	if err != nil {
		return nil, err
	}
	return &Sender{
		conn:           conn,
		addr:           udpAddr,
		window:         protocol.NewSlidingWindow(windowSize),
		rttEstimator:   protocol.NewRTTEstimator(),
		congestionCtrl: protocol.NewCongestionControl(float64(windowSize)),
		stats:          protocol.NewTransferStats(),
		windowSize:     windowSize,
		done:           make(chan struct{}),
		ackChan:        make(chan struct{}, windowSize),
		packetBuffer:   make(map[uint32][]byte),
	}, nil
}

func (s *Sender) SendFiles(files []string) error {
	s.stats.Start()
	for i := 0; i < int(s.windowSize); i++ {
		s.ackChan <- struct{}{}
	}
	for _, filePath := range files {
		if err := s.sendFile(filePath); err != nil {
			return err
		}
	}
	s.stats.Stop()
	return nil
}

func (s *Sender) sendFile(filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	fileInfo, err := file.Stat()
	if err != nil {
		return err
	}

	metaFrame := protocol.NewMETAFrame(0, filepath.Base(filePath), fileInfo.Size())
	_, err = s.conn.Write(metaFrame.Marshal())
	if err != nil {
		return err
	}

	buf := make([]byte, protocol.MaxPayloadSize)
	seqNum := uint32(0)

	go s.receiveACKs()

	for {
		n, err := file.Read(buf)
		if err != nil {
			if err.Error() == "EOF" {
				break
			}
			return err
		}
		if n == 0 {
			break
		}

		data := make([]byte, n)
		copy(data, buf[:n])

		<-s.ackChan

		frame := protocol.NewDataFrame(seqNum, data)
		frameBytes := frame.Marshal()

		s.packetBuffer[seqNum] = frameBytes
		s.window.Add(seqNum)

		_, err = s.conn.Write(frameBytes)
		if err != nil {
			return err
		}

		s.stats.AddBytes(int64(n))
		s.stats.AddPacket()
		seqNum++

		time.Sleep(1 * time.Millisecond)
	}

	finFrame := protocol.NewFINFrame(seqNum)
	_, err = s.conn.Write(finFrame.Marshal())
	if err != nil {
		return err
	}

	close(s.done)
	s.conn.Close()

	return nil
}

func (s *Sender) receiveACKs() {
	buf := make([]byte, 1500)
	for {
		select {
		case <-s.done:
			return
		default:
			s.conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			n, _, err := s.conn.ReadFromUDP(buf)
			if err != nil {
				continue
			}

			frame, err := protocol.ParseFrame(buf[:n])
			if err != nil {
				continue
			}

			switch f := frame.(type) {
			case *protocol.ACKFrame:
				s.handleACK(f)
			}
		}
	}
}

func (s *Sender) handleACK(ack *protocol.ACKFrame) {
	s.stats.AddAck()

	s.window.SetCapacity(uint32(ack.WindowSize()))

	ackedCount := 0

	for _, sackSeq := range ack.SACKBlocks() {
		if s.window.Contains(sackSeq) && !s.window.IsAcked(sackSeq) {
			s.window.Acknowledge(sackSeq)
			ackedCount++
			sentTime, ok := s.window.GetSentTime(sackSeq)
			if ok {
				rtt := time.Since(sentTime)
				s.rttEstimator.UpdateRTT(rtt.Seconds())
				s.stats.AddRTTSample(rtt)
			}
			s.congestionCtrl.OnAck(sackSeq)
		}
	}

	if ack.Seq() > 0 {
		for seq := uint32(0); seq < ack.Seq(); seq++ {
			if s.window.Contains(seq) && !s.window.IsAcked(seq) {
				s.window.Acknowledge(seq)
				ackedCount++
				sentTime, ok := s.window.GetSentTime(seq)
				if ok {
					rtt := time.Since(sentTime)
					s.rttEstimator.UpdateRTT(rtt.Seconds())
					s.stats.AddRTTSample(rtt)
				}
				s.congestionCtrl.OnAck(seq)
			}
		}
	}

	for i := 0; i < ackedCount; i++ {
		select {
		case s.ackChan <- struct{}{}:
		default:
		}
	}

	s.retransmitGaps(ack)
}

func (s *Sender) retransmitGaps(ack *protocol.ACKFrame) {
	rto := s.rttEstimator.RTO()
	now := time.Now()

	cumAck := ack.Seq()
	sackBlocks := make([]uint32, len(ack.SACKBlocks()))
	copy(sackBlocks, ack.SACKBlocks())
	sort.Slice(sackBlocks, func(i, j int) bool {
		return sackBlocks[i] < sackBlocks[j]
	})

	var gaps [][]uint32

	prev := cumAck
	for _, sack := range sackBlocks {
		if sack > prev {
			gaps = append(gaps, []uint32{prev, sack})
		}
		prev = sack + 1
	}

	for _, gap := range gaps {
		start, end := gap[0], gap[1]
		for seq := start; seq < end; seq++ {
			if s.window.IsUnacked(seq) {
				sentTime, ok := s.window.GetSentTime(seq)
				if !ok || now.Sub(sentTime) > rto/2 {
					if packet, ok := s.packetBuffer[seq]; ok {
						_, err := s.conn.Write(packet)
						if err == nil {
							s.stats.AddRetransmission()
							s.window.ResetSentTime(seq)
							s.congestionCtrl.OnTimeout()
						}
					}
				}
			}
		}
	}

	s.checkTimeoutRetransmissions()
}

func (s *Sender) checkTimeoutRetransmissions() {
	rto := s.rttEstimator.RTO()
	now := time.Now()

	for _, seq := range s.window.GetUnackedList() {
		sentTime, ok := s.window.GetSentTime(seq)
		if !ok {
			continue
		}
		if now.Sub(sentTime) > rto {
			if packet, ok := s.packetBuffer[seq]; ok {
				_, err := s.conn.Write(packet)
				if err == nil {
					s.stats.AddRetransmission()
					s.window.ResetSentTime(seq)
					s.congestionCtrl.OnTimeout()
				}
			}
		}
	}
}

func (s *Sender) Stats() *protocol.TransferStats {
	return s.stats
}

func (s *Sender) Close() {
	close(s.done)
	if s.conn != nil {
		s.conn.Close()
	}
}
