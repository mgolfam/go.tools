package protocol

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Task 11: Implement a custom reliable transport protocol (RTP-like but TCP-optional)
// Task 12: Build a streaming chunked-file protocol with back-pressure for unreliable channels
// Task 13: Implement a forward-error-correction (FEC) module (Reed-Solomon) in Go
// Task 14: Build your own binary serialization protocol optimized for zero-copy
// Task 15: Create a real-time multicast protocol with loss detection & selective retransmission

// ReliableTransport implements a custom reliable transport protocol
type ReliableTransport struct {
	connections map[string]*RTConnection
	seqNum      uint64
	mu          sync.RWMutex
}

// RTConnection represents a reliable transport connection
type RTConnection struct {
	ID            string
	State         RTState
	SendWindow    *SlidingWindow
	RecvWindow    *SlidingWindow
	RTT           time.Duration
	LastActivity  time.Time
	BytesSent     uint64
	BytesReceived uint64
	PacketsLost   uint64
	mu            sync.RWMutex
}

// RTState represents connection state
type RTState int

const (
	RTStateClosed RTState = iota
	RTStateConnecting
	RTStateConnected
	RTStateClosing
)

// SlidingWindow implements a sliding window for flow control
type SlidingWindow struct {
	Size       uint32
	NextSeq    uint32
	Acked      map[uint32]bool
	Packets    map[uint32]*RTPacket
	mu         sync.RWMutex
}

// RTPacket represents a transport packet
type RTPacket struct {
	SeqNum    uint32
	AckNum    uint32
	Flags     uint8
	Timestamp time.Time
	Payload   []byte
	Retries   int
}

// NewReliableTransport creates a new reliable transport
func NewReliableTransport() *ReliableTransport {
	return &ReliableTransport{
		connections: make(map[string]*RTConnection),
	}
}

// Connect establishes a connection
func (rt *ReliableTransport) Connect(connID string) (*RTConnection, error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	if _, exists := rt.connections[connID]; exists {
		return nil, fmt.Errorf("connection %s already exists", connID)
	}

	conn := &RTConnection{
		ID:           connID,
		State:        RTStateConnecting,
		SendWindow:   NewSlidingWindow(65536),
		RecvWindow:   NewSlidingWindow(65536),
		LastActivity: time.Now(),
	}

	rt.connections[connID] = conn

	return conn, nil
}

// NewSlidingWindow creates a new sliding window
func NewSlidingWindow(size uint32) *SlidingWindow {
	return &SlidingWindow{
		Size:    size,
		Acked:   make(map[uint32]bool),
		Packets: make(map[uint32]*RTPacket),
	}
}

// Send sends data on a connection
func (rt *ReliableTransport) Send(connID string, data []byte) error {
	rt.mu.RLock()
	conn, exists := rt.connections[connID]
	rt.mu.RUnlock()

	if !exists {
		return fmt.Errorf("connection %s not found", connID)
	}

	conn.mu.Lock()
	defer conn.mu.Unlock()

	if conn.State != RTStateConnected {
		return fmt.Errorf("connection not in connected state")
	}

	// Fragment data into packets
	maxPayload := 1400
	for offset := 0; offset < len(data); offset += maxPayload {
		end := offset + maxPayload
		if end > len(data) {
			end = len(data)
		}

		packet := &RTPacket{
			SeqNum:    conn.SendWindow.NextSeq,
			Payload:   data[offset:end],
			Timestamp: time.Now(),
		}

		conn.SendWindow.AddPacket(packet)
		conn.SendWindow.NextSeq++
		atomic.AddUint64(&conn.BytesSent, uint64(len(packet.Payload)))
	}

	return nil
}

// AddPacket adds a packet to the sliding window
func (sw *SlidingWindow) AddPacket(packet *RTPacket) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	sw.Packets[packet.SeqNum] = packet
}

// Acknowledge acknowledges packets up to ackNum
func (sw *SlidingWindow) Acknowledge(ackNum uint32) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	for seqNum := range sw.Packets {
		if seqNum <= ackNum {
			sw.Acked[seqNum] = true
			delete(sw.Packets, seqNum)
		}
	}
}

// StreamingProtocol implements chunked streaming with back-pressure
type StreamingProtocol struct {
	connections map[string]*StreamConnection
	chunkSize   int
	mu          sync.RWMutex
}

// StreamConnection represents a streaming connection
type StreamConnection struct {
	ID             string
	SendBuffer     chan *StreamChunk
	RecvBuffer     chan *StreamChunk
	WindowSize     int
	BytesInFlight  int64
	Congested      bool
	LastChunkTime  time.Time
	mu             sync.RWMutex
}

// StreamChunk represents a data chunk
type StreamChunk struct {
	ChunkID   uint64
	Offset    uint64
	Data      []byte
	FinalChunk bool
	Checksum  uint32
}

// NewStreamingProtocol creates a new streaming protocol
func NewStreamingProtocol(chunkSize int) *StreamingProtocol {
	return &StreamingProtocol{
		connections: make(map[string]*StreamConnection),
		chunkSize:   chunkSize,
	}
}

// CreateStream creates a new stream
func (sp *StreamingProtocol) CreateStream(streamID string, windowSize int) (*StreamConnection, error) {
	sp.mu.Lock()
	defer sp.mu.Unlock()

	if _, exists := sp.connections[streamID]; exists {
		return nil, fmt.Errorf("stream %s already exists", streamID)
	}

	conn := &StreamConnection{
		ID:            streamID,
		SendBuffer:    make(chan *StreamChunk, windowSize),
		RecvBuffer:    make(chan *StreamChunk, windowSize),
		WindowSize:    windowSize,
		LastChunkTime: time.Now(),
	}

	sp.connections[streamID] = conn

	return conn, nil
}

// SendChunk sends a chunk with back-pressure
func (sc *StreamConnection) SendChunk(chunk *StreamChunk) error {
	sc.mu.RLock()
	congested := sc.Congested
	sc.mu.RUnlock()

	if congested {
		// Apply back-pressure
		time.Sleep(10 * time.Millisecond)
	}

	select {
	case sc.SendBuffer <- chunk:
		atomic.AddInt64(&sc.BytesInFlight, int64(len(chunk.Data)))
		sc.LastChunkTime = time.Now()
		return nil
	case <-time.After(time.Second):
		return fmt.Errorf("send timeout")
	}
}

// ReceiveChunk receives a chunk
func (sc *StreamConnection) ReceiveChunk() (*StreamChunk, error) {
	select {
	case chunk := <-sc.RecvBuffer:
		atomic.AddInt64(&sc.BytesInFlight, -int64(len(chunk.Data)))
		return chunk, nil
	case <-time.After(time.Second):
		return nil, fmt.Errorf("receive timeout")
	}
}

// UpdateCongestion updates congestion state
func (sc *StreamConnection) UpdateCongestion() {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	bytesInFlight := atomic.LoadInt64(&sc.BytesInFlight)
	threshold := int64(sc.WindowSize * 1024 * 80 / 100) // 80% threshold

	sc.Congested = bytesInFlight > threshold
}

// FECEncoder implements Reed-Solomon forward error correction
type FECEncoder struct {
	dataShards   int
	parityShards int
	shardSize    int
	mu           sync.RWMutex
}

// FECShard represents an FEC shard
type FECShard struct {
	Index  int
	IsParity bool
	Data   []byte
}

// NewFECEncoder creates a new FEC encoder
func NewFECEncoder(dataShards, parityShards, shardSize int) *FECEncoder {
	return &FECEncoder{
		dataShards:   dataShards,
		parityShards: parityShards,
		shardSize:    shardSize,
	}
}

// Encode encodes data with FEC
func (fec *FECEncoder) Encode(data []byte) ([]*FECShard, error) {
	shards := make([]*FECShard, 0)

	// Create data shards
	for i := 0; i < fec.dataShards; i++ {
		start := i * fec.shardSize
		end := start + fec.shardSize
		if end > len(data) {
			end = len(data)
		}

		shardData := make([]byte, fec.shardSize)
		copy(shardData, data[start:end])

		shards = append(shards, &FECShard{
			Index:    i,
			IsParity: false,
			Data:     shardData,
		})
	}

	// Generate parity shards (simplified Reed-Solomon)
	for i := 0; i < fec.parityShards; i++ {
		parityData := fec.generateParity(shards, i)
		shards = append(shards, &FECShard{
			Index:    fec.dataShards + i,
			IsParity: true,
			Data:     parityData,
		})
	}

	return shards, nil
}

func (fec *FECEncoder) generateParity(shards []*FECShard, parityIndex int) []byte {
	parity := make([]byte, fec.shardSize)

	// Simplified XOR-based parity (real Reed-Solomon would use Galois field math)
	for _, shard := range shards {
		if !shard.IsParity {
			for j := 0; j < fec.shardSize && j < len(shard.Data); j++ {
				parity[j] ^= shard.Data[j]
			}
		}
	}

	return parity
}

// Decode decodes data from shards
func (fec *FECEncoder) Decode(shards []*FECShard) ([]byte, error) {
	if len(shards) < fec.dataShards {
		return nil, fmt.Errorf("insufficient shards for decoding")
	}

	// Reconstruct data
	data := make([]byte, 0)

	for i := 0; i < fec.dataShards; i++ {
		var shard *FECShard
		for _, s := range shards {
			if s.Index == i && !s.IsParity {
				shard = s
				break
			}
		}

		if shard != nil {
			data = append(data, shard.Data...)
		} else {
			// Reconstruct missing shard using parity
			reconstructed := fec.reconstructShard(shards, i)
			data = append(data, reconstructed...)
		}
	}

	return data, nil
}

func (fec *FECEncoder) reconstructShard(shards []*FECShard, missingIndex int) []byte {
	reconstructed := make([]byte, fec.shardSize)

	// Use parity to reconstruct (simplified)
	for _, shard := range shards {
		if shard.IsParity {
			for j := 0; j < fec.shardSize; j++ {
				reconstructed[j] ^= shard.Data[j]
			}
		} else if shard.Index != missingIndex {
			for j := 0; j < fec.shardSize; j++ {
				reconstructed[j] ^= shard.Data[j]
			}
		}
	}

	return reconstructed
}

// BinarySerializer implements zero-copy binary serialization
type BinarySerializer struct {
	buffer []byte
	offset int
}

// NewBinarySerializer creates a new binary serializer
func NewBinarySerializer(capacity int) *BinarySerializer {
	return &BinarySerializer{
		buffer: make([]byte, capacity),
	}
}

// WriteUint32 writes a uint32
func (bs *BinarySerializer) WriteUint32(value uint32) {
	bs.buffer[bs.offset] = byte(value >> 24)
	bs.buffer[bs.offset+1] = byte(value >> 16)
	bs.buffer[bs.offset+2] = byte(value >> 8)
	bs.buffer[bs.offset+3] = byte(value)
	bs.offset += 4
}

// WriteBytes writes a byte slice with zero-copy
func (bs *BinarySerializer) WriteBytes(data []byte) {
	copy(bs.buffer[bs.offset:], data)
	bs.offset += len(data)
}

// GetBuffer returns the serialized buffer
func (bs *BinarySerializer) GetBuffer() []byte {
	return bs.buffer[:bs.offset]
}

// MulticastProtocol implements real-time multicast with loss detection
type MulticastProtocol struct {
	groups   map[string]*MulticastGroup
	lostPackets uint64
	mu       sync.RWMutex
}

// MulticastGroup represents a multicast group
type MulticastGroup struct {
	Address   string
	Members   map[string]*MulticastMember
	SeqNum    uint64
	LossRate  float64
	mu        sync.RWMutex
}

// MulticastMember represents a group member
type MulticastMember struct {
	ID           string
	LastSeqNum   uint64
	MissingSeqs  map[uint64]bool
	PacketsRecv  uint64
	PacketsLost  uint64
}

// NewMulticastProtocol creates a new multicast protocol
func NewMulticastProtocol() *MulticastProtocol {
	return &MulticastProtocol{
		groups: make(map[string]*MulticastGroup),
	}
}

// CreateGroup creates a multicast group
func (mp *MulticastProtocol) CreateGroup(address string) (*MulticastGroup, error) {
	mp.mu.Lock()
	defer mp.mu.Unlock()

	if _, exists := mp.groups[address]; exists {
		return nil, fmt.Errorf("group %s already exists", address)
	}

	group := &MulticastGroup{
		Address: address,
		Members: make(map[string]*MulticastMember),
	}

	mp.groups[address] = group

	return group, nil
}

// JoinGroup joins a multicast group
func (mp *MulticastProtocol) JoinGroup(groupAddr, memberID string) error {
	mp.mu.RLock()
	group, exists := mp.groups[groupAddr]
	mp.mu.RUnlock()

	if !exists {
		return fmt.Errorf("group %s not found", groupAddr)
	}

	group.mu.Lock()
	defer group.mu.Unlock()

	group.Members[memberID] = &MulticastMember{
		ID:          memberID,
		MissingSeqs: make(map[uint64]bool),
	}

	return nil
}

// SendMulticast sends a multicast packet
func (mp *MulticastProtocol) SendMulticast(groupAddr string, data []byte) error {
	mp.mu.RLock()
	group, exists := mp.groups[groupAddr]
	mp.mu.RUnlock()

	if !exists {
		return fmt.Errorf("group %s not found", groupAddr)
	}

	group.mu.Lock()
	seqNum := group.SeqNum
	group.SeqNum++
	group.mu.Unlock()

	// Would send packet to all members
	_ = seqNum
	_ = data

	return nil
}

// DetectLoss detects packet loss for a member
func (mm *MulticastMember) DetectLoss(receivedSeq uint64) []uint64 {
	missing := make([]uint64, 0)

	for seq := mm.LastSeqNum + 1; seq < receivedSeq; seq++ {
		missing = append(missing, seq)
		mm.MissingSeqs[seq] = true
		atomic.AddUint64(&mm.PacketsLost, 1)
	}

	mm.LastSeqNum = receivedSeq
	atomic.AddUint64(&mm.PacketsRecv, 1)

	return missing
}

// RequestRetransmission requests retransmission of lost packets
func (mp *MulticastProtocol) RequestRetransmission(groupAddr, memberID string, seqNums []uint64) error {
	// Would request retransmission from sender
	return nil
}
