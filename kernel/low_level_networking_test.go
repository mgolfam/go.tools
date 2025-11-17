package kernel

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEpollServer(t *testing.T) {
	// Note: This test may require elevated permissions
	server, err := NewEpollServer("127.0.0.1", 0) // Port 0 for random port
	if err != nil {
		t.Skipf("Skipping epoll test (requires permissions): %v", err)
		return
	}
	defer server.Stop()

	assert.NotNil(t, server)
	assert.Greater(t, server.listenFd, 0)
	assert.Greater(t, server.epollFd, 0)
}

func TestIOUringEngine(t *testing.T) {
	engine := NewIOUringEngine(128)
	assert.NotNil(t, engine)

	err := engine.Start()
	assert.NoError(t, err)

	engine.Stop()
}

func TestXDPForwarder(t *testing.T) {
	fwd := NewXDPForwarder("lo", 0)
	assert.NotNil(t, fwd)

	err := fwd.Start()
	assert.NoError(t, err)

	fwd.Stop()
}

func TestNetworkStack(t *testing.T) {
	mac, _ := net.ParseMAC("00:11:22:33:44:55")
	ip := net.ParseIP("192.168.1.1")

	stack, err := NewNetworkStack("lo", mac, ip)
	if err != nil {
		t.Skipf("Skipping network stack test (requires permissions): %v", err)
		return
	}
	defer stack.Close()

	assert.NotNil(t, stack)
}

func TestARPPacketEncode(t *testing.T) {
	mac, _ := net.ParseMAC("00:11:22:33:44:55")
	ip := net.ParseIP("192.168.1.1")

	stack, err := NewNetworkStack("lo", mac, ip)
	if err != nil {
		t.Skipf("Skipping ARP test: %v", err)
		return
	}
	defer stack.Close()

	arp := &ARPPacket{
		HardwareType: 1,
		ProtocolType: 0x0800,
		HardwareSize: 6,
		ProtocolSize: 4,
		Opcode:       1,
		SenderMAC:    mac,
		SenderIP:     ip,
		TargetMAC:    net.HardwareAddr{0, 0, 0, 0, 0, 0},
		TargetIP:     net.ParseIP("192.168.1.2"),
	}

	packet := stack.encodeARP(arp)
	assert.Len(t, packet, 28)
}

func TestSYNScanner(t *testing.T) {
	srcIP := net.ParseIP("127.0.0.1")

	scanner, err := NewSYNScanner(srcIP)
	if err != nil {
		t.Skipf("Skipping SYN scanner test (requires permissions): %v", err)
		return
	}
	defer scanner.Close()

	assert.NotNil(t, scanner)
}

func TestBBRCongestionControl(t *testing.T) {
	bbr := NewBBRCongestionControl()
	assert.NotNil(t, bbr)

	initialCwnd := bbr.GetCwnd()
	assert.Greater(t, initialCwnd, uint32(0))

	// Simulate ACK
	bbr.OnAck(1500, 50*1000000) // 50ms in nanoseconds

	// Cwnd should be updated
	newCwnd := bbr.GetCwnd()
	assert.Greater(t, newCwnd, uint32(0))
}

func TestEBPFProgram(t *testing.T) {
	ebpf := NeweBPFProgram()
	assert.NotNil(t, ebpf)

	err := ebpf.Load([]byte{})
	assert.NoError(t, err)
	assert.True(t, ebpf.loaded)
}

func TestDHCPServer(t *testing.T) {
	dhcp := NewDHCPServer()
	assert.NotNil(t, dhcp)

	ip, err := dhcp.HandleDiscover("00:11:22:33:44:55")
	assert.NoError(t, err)
	assert.NotNil(t, ip)
}

func TestQUICDissector(t *testing.T) {
	qd := NewQUICDissector()
	assert.NotNil(t, qd)

	err := qd.Dissect([]byte("test packet"))
	assert.NoError(t, err)
	assert.Len(t, qd.packets, 1)
}

func TestDNSResolver(t *testing.T) {
	dns := NewDNSResolver()
	assert.NotNil(t, dns)

	// Test with localhost
	ip, err := dns.Resolve("localhost")
	if err != nil {
		t.Skipf("DNS resolution failed: %v", err)
		return
	}
	assert.NotNil(t, ip)

	// Second call should hit cache
	ip2, err := dns.Resolve("localhost")
	assert.NoError(t, err)
	assert.Equal(t, ip, ip2)
}

func TestHtons(t *testing.T) {
	result := htons(0x1234)
	assert.Equal(t, uint16(0x3412), result)
}

func TestNtohs(t *testing.T) {
	result := ntohs(0x3412)
	assert.Equal(t, uint16(0x1234), result)
}

func TestMmapBuffer(t *testing.T) {
	buf, err := NewMmapBuffer(4096)
	if err != nil {
		t.Skipf("Skipping mmap test: %v", err)
		return
	}
	defer buf.Close()

	assert.NotNil(t, buf)
	assert.Equal(t, 4096, buf.size)
	assert.Len(t, buf.data, 4096)
}

func TestCalculateChecksum(t *testing.T) {
	mac, _ := net.ParseMAC("00:11:22:33:44:55")
	ip := net.ParseIP("192.168.1.1")

	stack, err := NewNetworkStack("lo", mac, ip)
	if err != nil {
		t.Skipf("Skipping checksum test: %v", err)
		return
	}
	defer stack.Close()

	data := []byte{0x00, 0x01, 0x02, 0x03}
	checksum := stack.calculateChecksum(data)
	assert.Greater(t, checksum, uint16(0))
}
