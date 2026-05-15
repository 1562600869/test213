package transfer

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"udp-file-transfer/protocol"
)

type Receiver struct {
	conn       *net.UDPConn
	addr       *net.UDPAddr
	buffer     *protocol.ReceiverBuffer
	outputDir  string
	windowSize uint32
}

func NewReceiver(port int, outputDir string, windowSize uint32) (*Receiver, error) {
	addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf(":%d", port))
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return nil, err
	}
	return &Receiver{
		conn:       conn,
		addr:       addr,
		buffer:     protocol.NewReceiverBuffer(windowSize),
		outputDir:  outputDir,
		windowSize: windowSize,
	}, nil
}

func (r *Receiver) Receive() error {
	buf := make([]byte, 1500)
	var currentFile *os.File
	var currentFileName string
	var receivedSize int64

	for {
		n, remoteAddr, err := r.conn.ReadFromUDP(buf)
		if err != nil {
			return err
		}

		frame, err := protocol.ParseFrame(buf[:n])
		if err != nil {
			continue
		}

		switch f := frame.(type) {
		case *protocol.METAFrame:
			if currentFile != nil {
				currentFile.Close()
			}
			currentFileName = f.Name()
			receivedSize = 0

			filePath := filepath.Join(r.outputDir, currentFileName)
			currentFile, err = os.Create(filePath)
			if err != nil {
				return err
			}

			r.buffer = protocol.NewReceiverBuffer(r.windowSize)

		case *protocol.DataFrame:
			r.buffer.Add(f.Seq(), f.Payload())

			for _, data := range r.buffer.ReadAvailable() {
				if currentFile != nil {
					currentFile.Write(data)
					receivedSize += int64(len(data))
				}
			}

			ack := protocol.NewACKFrame(
				r.buffer.NextExpected(),
				r.buffer.WindowSize(),
				r.buffer.GetSACKBlocks(),
			)
			r.conn.WriteToUDP(ack.Marshal(), remoteAddr)

		case *protocol.FINFrame:
			for _, data := range r.buffer.ReadAvailable() {
				if currentFile != nil {
					currentFile.Write(data)
					receivedSize += int64(len(data))
				}
			}
			if currentFile != nil {
				currentFile.Close()
				currentFile = nil
			}
			return nil
		}
	}
}

func (r *Receiver) Close() {
	if r.conn != nil {
		r.conn.Close()
	}
}
