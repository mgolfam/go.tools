package advanced_network

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNetpoller(t *testing.T) {
	np := NewNetpoller()
	assert.NotNil(t, np)

	err := np.Register(1)
	assert.NoError(t, err)

	np.Unregister(1)
}

func TestMultiProtocolServer(t *testing.T) {
	mps := NewMultiProtocolServer()
	assert.NotNil(t, mps)

	handler := func(conn net.Conn) error {
		conn.Close()
		return nil
	}

	mps.RegisterHandler(ProtocolTCP, handler)
}

func TestMultiTenantEngine(t *testing.T) {
	mte := NewMultiTenantEngine()
	assert.NotNil(t, mte)

	limits := &TenantLimits{
		MaxConnections: 10,
		MaxBandwidth:   1000000,
		RateLimit:      100,
	}

	mte.RegisterTenant("tenant1", limits)

	connections := mte.GetConnections("tenant1")
	assert.Len(t, connections, 0)
}

func TestGracefulServer(t *testing.T) {
	gs := NewGracefulServer()
	assert.NotNil(t, gs)
}

func TestTCPMultiplexer(t *testing.T) {
	// Create a pipe for testing
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	tm := NewTCPMultiplexer(conn1)
	assert.NotNil(t, tm)

	stream := tm.CreateStream()
	assert.NotNil(t, stream)

	err := tm.Send(stream.ID, []byte("test data"))
	assert.NoError(t, err)

	tm.CloseStream(stream.ID)
}

func TestProtocolFramework(t *testing.T) {
	pf := NewProtocolFramework()
	assert.NotNil(t, pf)

	http1 := &HTTP1Module{}
	pf.RegisterModule(http1)
}

func TestStatefulFirewall(t *testing.T) {
	sf := NewStatefulFirewall()
	assert.NotNil(t, sf)

	srcIP := net.ParseIP("192.168.1.1")
	dstIP := net.ParseIP("192.168.1.2")

	rule := FirewallRule{
		Action: "allow",
		SrcIP:  srcIP,
		DstIP:  dstIP,
		Port:   80,
	}

	sf.AddRule(rule)
	sf.TrackConnection(srcIP, 12345, dstIP, 80)

	allowed := sf.CheckPacket(srcIP, 12345, dstIP, 80)
	assert.True(t, allowed)
}

func TestTranslationProxy(t *testing.T) {
	tp := NewTranslationProxy()
	assert.NotNil(t, tp)

	// Test stop without starting
	err := tp.Stop(context.Background())
	assert.NoError(t, err)
}

func TestEventBus(t *testing.T) {
	eb := NewEventBus(100, 10)
	assert.NotNil(t, eb)

	ch := eb.Subscribe("test-event")
	assert.NotNil(t, ch)

	event := Event{
		Type:      "test-event",
		Data:      []byte("test data"),
		Timestamp: time.Now(),
	}

	eb.Publish(event)

	// Give time for event to be processed
	time.Sleep(50 * time.Millisecond)
}

func TestJitterBuffer(t *testing.T) {
	jb := NewJitterBuffer()
	assert.NotNil(t, jb)

	chunk := &StreamChunk{
		SeqNum:    0,
		Data:      []byte("test data"),
		Timestamp: time.Now(),
	}

	jb.Add(chunk)

	retrieved, exists := jb.GetNext()
	assert.True(t, exists)
	assert.Equal(t, chunk.SeqNum, retrieved.SeqNum)
}

func TestStreamingServer(t *testing.T) {
	ss := NewStreamingServer()
	assert.NotNil(t, ss)

	ss.AddClient("client1")

	chunk := &StreamChunk{
		SeqNum:    0,
		Data:      []byte("test data"),
		Timestamp: time.Now(),
	}

	err := ss.SendChunk("client1", chunk)
	assert.NoError(t, err)

	ss.SetPushRate(1000)
	assert.Equal(t, int64(1000), ss.GetPushRate())
}

func TestReadWithTimeout(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	// Write some data
	go func() {
		conn2.Write([]byte("test data"))
	}()

	data, err := ReadWithTimeout(conn1, time.Second)
	assert.NoError(t, err)
	assert.NotNil(t, data)
}

func TestWriteWithTimeout(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	// Read in background
	go func() {
		buf := make([]byte, 1024)
		conn2.Read(buf)
	}()

	err := WriteWithTimeout(conn1, []byte("test data"), time.Second)
	assert.NoError(t, err)
}
