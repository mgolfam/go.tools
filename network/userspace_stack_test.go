package network

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestUserSpaceStack(t *testing.T) {
	ip := net.ParseIP("192.168.1.1")
	mask := net.CIDRMask(24, 32)

	stack := NewUserSpaceStack("tap0", ip, mask)
	assert.NotNil(t, stack)
	assert.Equal(t, "tap0", stack.iface.name)
}

func TestARPTable(t *testing.T) {
	arpTable := NewARPTable()

	ip := net.ParseIP("192.168.1.1")
	mac, _ := net.ParseMAC("00:11:22:33:44:55")

	arpTable.AddEntry(ip, mac)

	foundMAC, exists := arpTable.Lookup(ip)
	assert.True(t, exists)
	assert.Equal(t, mac, foundMAC)
}

func TestRoutingTable(t *testing.T) {
	rt := NewRoutingTable()

	_, destNet, _ := net.ParseCIDR("10.0.0.0/8")
	gateway := net.ParseIP("192.168.1.1")

	rt.AddRoute(destNet, gateway, "eth0", 10)

	route, err := rt.Lookup(net.ParseIP("10.1.1.1"))
	assert.NoError(t, err)
	assert.NotNil(t, route)
}

func TestCNIPlugin(t *testing.T) {
	_, subnet, _ := net.ParseCIDR("10.244.0.0/24")
	gateway := net.ParseIP("10.244.0.1")

	cni := NewCNIPlugin("test-cni", "1.0.0", "cni0", subnet, gateway)
	assert.NotNil(t, cni)

	result, err := cni.AddContainer("container1", "/var/run/netns/test")
	assert.NoError(t, err)
	assert.NotNil(t, result.IP)
}
