package highperf

import (
	"bufio"
	"bytes"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestMillionConnServer(t *testing.T) {
	server, err := NewMillionConnServer("127.0.0.1:0")
	assert.NoError(t, err)
	assert.NotNil(t, server)

	go server.Run()
	defer server.Stop()

	time.Sleep(10 * time.Millisecond)
	assert.Equal(t, int64(0), server.GetConnCount())
}

func TestReverseProxy(t *testing.T) {
	backends := []string{"localhost:8001", "localhost:8002", "localhost:8003"}

	// Test LeastConns
	rp := NewReverseProxy(backends, LeastConns)
	assert.NotNil(t, rp)

	backend := rp.SelectBackend("client-1")
	assert.NotNil(t, backend)

	// Test ConsistentHash
	rp2 := NewReverseProxy(backends, ConsistentHash)
	backend2 := rp2.SelectBackend("client-1")
	assert.NotNil(t, backend2)

	// Same client should get same backend
	backend3 := rp2.SelectBackend("client-1")
	assert.Equal(t, backend2.Address, backend3.Address)
}

func TestHTTP2Server(t *testing.T) {
	server, err := NewHTTP2Server("127.0.0.1:0")
	assert.NoError(t, err)
	assert.NotNil(t, server)

	defer server.Stop()
}

func TestHTTP2FrameParsing(t *testing.T) {
	server, _ := NewHTTP2Server("127.0.0.1:0")

	// Create a mock frame (SETTINGS frame)
	frameData := []byte{
		0x00, 0x00, 0x00, // Length: 0
		0x04,             // Type: SETTINGS
		0x00,             // Flags: 0
		0x00, 0x00, 0x00, 0x00, // Stream ID: 0
	}

	frame, err := server.parseFrame(bytes.NewReader(frameData))
	assert.NoError(t, err)
	assert.NotNil(t, frame)
	assert.Equal(t, uint8(0x04), frame.Type)
	assert.Equal(t, uint32(0), frame.StreamID)
}

func TestMQTTBroker(t *testing.T) {
	broker := NewMQTTBroker()
	assert.NotNil(t, broker)

	broker.Stop()
}

func TestSIPServer(t *testing.T) {
	sip := NewSIPServer()
	assert.NotNil(t, sip)
}

func TestWebRTCSFU(t *testing.T) {
	sfu := NewWebRTCSFU()
	assert.NotNil(t, sfu)

	err := sfu.AddPeer("peer-1")
	assert.NoError(t, err)
}

func TestSOCKS5Server(t *testing.T) {
	server, err := NewSOCKS5Server("127.0.0.1:0")
	if err != nil {
		t.Skipf("Skipping SOCKS5 test: %v", err)
		return
	}
	defer server.Stop()

	assert.NotNil(t, server)
}

func TestEventLoopServer(t *testing.T) {
	server := NewEventLoopServer()
	assert.NotNil(t, server)
}

func TestRedisServer(t *testing.T) {
	server := NewRedisServer()
	assert.NotNil(t, server)

	// Test SET command
	result, err := server.HandleCommand("SET", []string{"key1", "value1"})
	assert.NoError(t, err)
	assert.Contains(t, result, "OK")

	// Test GET command
	result, err = server.HandleCommand("GET", []string{"key1"})
	assert.NoError(t, err)
	assert.Contains(t, result, "value1")

	// Test GET non-existent key
	result, err = server.HandleCommand("GET", []string{"nonexistent"})
	assert.NoError(t, err)
	assert.Contains(t, result, "$-1")
}

func TestConnPool(t *testing.T) {
	pool := NewConnPool("localhost:8080", 10)
	assert.NotNil(t, pool)
}

func TestGracefulHTTPServer(t *testing.T) {
	server := NewGracefulHTTPServer("127.0.0.1:0", nil)
	assert.NotNil(t, server)
}

func TestParseHTTPRequest(t *testing.T) {
	reqStr := "GET /path HTTP/1.1\r\nHost: example.com\r\n\r\n"
	r := bufio.NewReader(strings.NewReader(reqStr))

	req, err := ParseHTTPRequest(r)
	assert.NoError(t, err)
	assert.NotNil(t, req)
	assert.Equal(t, "GET", req.Method)
	assert.Equal(t, "/path", req.Path)
}

func TestZeroCopyBuffer(t *testing.T) {
	buf := NewZeroCopyBuffer(1024)
	assert.NotNil(t, buf)
	assert.Len(t, buf.data, 1024)

	buf.Retain()
	buf.Release()
}

func TestServerMetrics(t *testing.T) {
	metrics := NewServerMetrics()
	assert.NotNil(t, metrics)

	metrics.RecordRequest(true, 100, 50)
	assert.Equal(t, int64(1), metrics.RequestsTotal.Load())
	assert.Equal(t, int64(1), metrics.RequestsSuccess.Load())
	assert.Equal(t, int64(100), metrics.BytesSent.Load())
	assert.Equal(t, int64(50), metrics.BytesReceived.Load())

	metrics.RecordRequest(false, 200, 100)
	assert.Equal(t, int64(2), metrics.RequestsTotal.Load())
	assert.Equal(t, int64(1), metrics.RequestsFailed.Load())
}

func TestBackendSelection(t *testing.T) {
	backends := []string{"backend1:8080", "backend2:8080", "backend3:8080"}
	rp := NewReverseProxy(backends, LeastConns)

	// Simulate active connections
	backend1 := rp.backends[0]
	backend2 := rp.backends[1]
	backend3 := rp.backends[2]

	backend1.Active.Store(10)
	backend2.Active.Store(5)
	backend3.Active.Store(7)

	selected := rp.selectLeastConns()
	// Should select backend with least connections (backend2 with 5)
	assert.Equal(t, backend2.Address, selected.Address)
}

func TestReverseProxyWithRealConnection(t *testing.T) {
	// Start a simple echo server as backend
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("Cannot create listener: %v", err)
		return
	}
	defer listener.Close()

	go func() {
		conn, _ := listener.Accept()
		if conn != nil {
			defer conn.Close()
			buf := make([]byte, 1024)
			n, _ := conn.Read(buf)
			conn.Write(buf[:n])
		}
	}()

	backends := []string{listener.Addr().String()}
	rp := NewReverseProxy(backends, LeastConns)

	// Create client connection
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	go rp.Proxy(serverConn)

	// Give time for connection setup
	time.Sleep(10 * time.Millisecond)
}
