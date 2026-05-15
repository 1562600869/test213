package protocol

import (
	"encoding/binary"
	"errors"
)

const (
	FrameTypeDATA   = 0x01
	FrameTypeACK    = 0x02
	FrameTypeNACK   = 0x03
	FrameTypeFIN    = 0x04
	FrameTypeERROR  = 0x05
	FrameTypeMETA   = 0x06

	FrameHeaderSize = 4
	MaxPayloadSize  = 1400
)

var (
	ErrInvalidFrameType = errors.New("invalid frame type")
	ErrFrameTooSmall     = errors.New("frame too small")
	ErrInvalidChecksum   = errors.New("invalid checksum")
)

type Frame interface {
	Type() uint8
	Seq() uint32
	Marshal() []byte
	Unmarshal([]byte) error
}

type DataFrame struct {
	seqNum  uint32
	payload []byte
}

func NewDataFrame(seqNum uint32, payload []byte) *DataFrame {
	return &DataFrame{seqNum: seqNum, payload: payload}
}

func (f *DataFrame) Type() uint8  { return FrameTypeDATA }
func (f *DataFrame) Seq() uint32   { return f.seqNum }
func (f *DataFrame) Payload() []byte { return f.payload }

func (f *DataFrame) Marshal() []byte {
	buf := make([]byte, FrameHeaderSize+4+len(f.payload))
	buf[0] = FrameTypeDATA
	binary.BigEndian.PutUint16(buf[1:3], uint16(4+len(f.payload)))
	buf[3] = 0
	binary.BigEndian.PutUint32(buf[FrameHeaderSize:FrameHeaderSize+4], f.seqNum)
	copy(buf[FrameHeaderSize+4:], f.payload)
	return buf
}

func (f *DataFrame) Unmarshal(data []byte) error {
	if len(data) < FrameHeaderSize+4 {
		return ErrFrameTooSmall
	}
	if data[0] != FrameTypeDATA {
		return ErrInvalidFrameType
	}
	payloadLen := int(binary.BigEndian.Uint16(data[1:3]))
	if len(data) < FrameHeaderSize+payloadLen {
		return ErrFrameTooSmall
	}
	f.seqNum = binary.BigEndian.Uint32(data[FrameHeaderSize : FrameHeaderSize+4])
	f.payload = make([]byte, payloadLen-4)
	copy(f.payload, data[FrameHeaderSize+4:FrameHeaderSize+payloadLen])
	return nil
}

type ACKFrame struct {
	seqNum     uint32
	windowSize uint16
	sackBlocks []uint32
}

func NewACKFrame(seqNum uint32, windowSize uint16, sackBlocks []uint32) *ACKFrame {
	return &ACKFrame{seqNum: seqNum, windowSize: windowSize, sackBlocks: sackBlocks}
}

func (f *ACKFrame) Type() uint8     { return FrameTypeACK }
func (f *ACKFrame) Seq() uint32      { return f.seqNum }
func (f *ACKFrame) WindowSize() uint16 { return f.windowSize }
func (f *ACKFrame) SACKBlocks() []uint32 { return f.sackBlocks }

func (f *ACKFrame) Marshal() []byte {
	buf := make([]byte, FrameHeaderSize+4+2+len(f.sackBlocks)*4)
	buf[0] = FrameTypeACK
	binary.BigEndian.PutUint16(buf[1:3], uint16(4+2+len(f.sackBlocks)*4))
	buf[3] = 0
	binary.BigEndian.PutUint32(buf[FrameHeaderSize:FrameHeaderSize+4], f.seqNum)
	binary.BigEndian.PutUint16(buf[FrameHeaderSize+4:FrameHeaderSize+6], f.windowSize)
	for i, block := range f.sackBlocks {
		binary.BigEndian.PutUint32(buf[FrameHeaderSize+6+i*4:], block)
	}
	return buf
}

func (f *ACKFrame) Unmarshal(data []byte) error {
	if len(data) < FrameHeaderSize+6 {
		return ErrFrameTooSmall
	}
	if data[0] != FrameTypeACK {
		return ErrInvalidFrameType
	}
	payloadLen := int(binary.BigEndian.Uint16(data[1:3]))
	if len(data) < FrameHeaderSize+payloadLen {
		return ErrFrameTooSmall
	}
	f.seqNum = binary.BigEndian.Uint32(data[FrameHeaderSize : FrameHeaderSize+4])
	f.windowSize = binary.BigEndian.Uint16(data[FrameHeaderSize+4 : FrameHeaderSize+6])
	sackCount := (payloadLen - 6) / 4
	f.sackBlocks = make([]uint32, sackCount)
	for i := 0; i < sackCount; i++ {
		f.sackBlocks[i] = binary.BigEndian.Uint32(data[FrameHeaderSize+6+i*4 : FrameHeaderSize+6+(i+1)*4])
	}
	return nil
}

type NACKFrame struct {
	seqNum uint32
}

func (f *NACKFrame) Type() uint8  { return FrameTypeNACK }
func (f *NACKFrame) Seq() uint32   { return f.seqNum }

func (f *NACKFrame) Marshal() []byte {
	buf := make([]byte, FrameHeaderSize+4)
	buf[0] = FrameTypeNACK
	binary.BigEndian.PutUint16(buf[1:3], 4)
	buf[3] = 0
	binary.BigEndian.PutUint32(buf[FrameHeaderSize:], f.seqNum)
	return buf
}

func (f *NACKFrame) Unmarshal(data []byte) error {
	if len(data) < FrameHeaderSize+4 {
		return ErrFrameTooSmall
	}
	if data[0] != FrameTypeNACK {
		return ErrInvalidFrameType
	}
	f.seqNum = binary.BigEndian.Uint32(data[FrameHeaderSize:])
	return nil
}

type FINFrame struct {
	seqNum uint32
}

func NewFINFrame(seqNum uint32) *FINFrame {
	return &FINFrame{seqNum: seqNum}
}

func (f *FINFrame) Type() uint8  { return FrameTypeFIN }
func (f *FINFrame) Seq() uint32   { return f.seqNum }

func (f *FINFrame) Marshal() []byte {
	buf := make([]byte, FrameHeaderSize+4)
	buf[0] = FrameTypeFIN
	binary.BigEndian.PutUint16(buf[1:3], 4)
	buf[3] = 0
	binary.BigEndian.PutUint32(buf[FrameHeaderSize:FrameHeaderSize+4], f.seqNum)
	return buf
}

func (f *FINFrame) Unmarshal(data []byte) error {
	if len(data) < FrameHeaderSize+4 {
		return ErrFrameTooSmall
	}
	if data[0] != FrameTypeFIN {
		return ErrInvalidFrameType
	}
	f.seqNum = binary.BigEndian.Uint32(data[FrameHeaderSize : FrameHeaderSize+4])
	return nil
}

type ERRORFrame struct {
	seqNum  uint32
	message string
}

func NewERRORFrame(seqNum uint32, message string) *ERRORFrame {
	return &ERRORFrame{seqNum: seqNum, message: message}
}

func (f *ERRORFrame) Type() uint8  { return FrameTypeERROR }
func (f *ERRORFrame) Seq() uint32   { return f.seqNum }
func (f *ERRORFrame) Message() string { return f.message }

func (f *ERRORFrame) Marshal() []byte {
	msgBytes := []byte(f.message)
	buf := make([]byte, FrameHeaderSize+4+len(msgBytes))
	buf[0] = FrameTypeERROR
	binary.BigEndian.PutUint16(buf[1:3], uint16(4+len(msgBytes)))
	buf[3] = 0
	binary.BigEndian.PutUint32(buf[FrameHeaderSize:FrameHeaderSize+4], f.seqNum)
	copy(buf[FrameHeaderSize+4:], msgBytes)
	return buf
}

func (f *ERRORFrame) Unmarshal(data []byte) error {
	if len(data) < FrameHeaderSize+4 {
		return ErrFrameTooSmall
	}
	if data[0] != FrameTypeERROR {
		return ErrInvalidFrameType
	}
	payloadLen := int(binary.BigEndian.Uint16(data[1:3]))
	if len(data) < FrameHeaderSize+payloadLen {
		return ErrFrameTooSmall
	}
	f.seqNum = binary.BigEndian.Uint32(data[FrameHeaderSize : FrameHeaderSize+4])
	f.message = string(data[FrameHeaderSize+4 : FrameHeaderSize+payloadLen])
	return nil
}

type METAFrame struct {
	seqNum  uint32
	name    string
	size    int64
}

func NewMETAFrame(seqNum uint32, name string, size int64) *METAFrame {
	return &METAFrame{seqNum: seqNum, name: name, size: size}
}

func (f *METAFrame) Type() uint8  { return FrameTypeMETA }
func (f *METAFrame) Seq() uint32   { return f.seqNum }
func (f *METAFrame) Name() string { return f.name }
func (f *METAFrame) Size() int64 { return f.size }

func (f *METAFrame) Marshal() []byte {
	nameBytes := []byte(f.name)
	buf := make([]byte, FrameHeaderSize+4+8+len(nameBytes))
	buf[0] = FrameTypeMETA
	binary.BigEndian.PutUint16(buf[1:3], uint16(4+8+len(nameBytes)))
	buf[3] = 0
	binary.BigEndian.PutUint32(buf[FrameHeaderSize:FrameHeaderSize+4], f.seqNum)
	binary.BigEndian.PutUint64(buf[FrameHeaderSize+4:FrameHeaderSize+12], uint64(f.size))
	copy(buf[FrameHeaderSize+12:], nameBytes)
	return buf
}

func (f *METAFrame) Unmarshal(data []byte) error {
	if len(data) < FrameHeaderSize+12 {
		return ErrFrameTooSmall
	}
	if data[0] != FrameTypeMETA {
		return ErrInvalidFrameType
	}
	payloadLen := int(binary.BigEndian.Uint16(data[1:3]))
	if len(data) < FrameHeaderSize+payloadLen {
		return ErrFrameTooSmall
	}
	f.seqNum = binary.BigEndian.Uint32(data[FrameHeaderSize : FrameHeaderSize+4])
	f.size = int64(binary.BigEndian.Uint64(data[FrameHeaderSize+4 : FrameHeaderSize+12]))
	f.name = string(data[FrameHeaderSize+12 : FrameHeaderSize+payloadLen])
	return nil
}

func ParseFrame(data []byte) (Frame, error) {
	if len(data) < FrameHeaderSize {
		return nil, ErrFrameTooSmall
	}
	frameType := data[0]
	var f Frame
	switch frameType {
	case FrameTypeDATA:
		f = &DataFrame{}
	case FrameTypeACK:
		f = &ACKFrame{}
	case FrameTypeNACK:
		f = &NACKFrame{}
	case FrameTypeFIN:
		f = &FINFrame{}
	case FrameTypeERROR:
		f = &ERRORFrame{}
	case FrameTypeMETA:
		f = &METAFrame{}
	default:
		return nil, ErrInvalidFrameType
	}
	err := f.Unmarshal(data)
	return f, err
}
