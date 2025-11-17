package network

import (
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"time"
)

// Task 1: Implement a user-space network stack using TAP/TUN interfaces (ARP, IP, TCP)
// Task 2: Create a user-mode router (like FRRouting-lite) with routing table updates
// Task 3: Implement a container networking plugin (CNI) from scratch

// UserSpaceStack implements a user-space network stack
type UserSpaceStack struct {
	iface      *TAPInterface
	arpTable   *ARPTable
	ipLayer    *IPLayer
	tcpLayer   *TCPLayer
	routingTable *RoutingTable
	mu         sync.RWMutex
}

// TAPInterface represents a TAP/TUN interface
type TAPInterface struct {
	name       string
	mtu        int
	hwAddr     net.HardwareAddr
	ipAddr     net.IP
	netmask    net.IPMask
	fd         int
	rxPackets  uint64
	txPackets  uint64
	mu         sync.RWMutex
}

// ARPTable maintains ARP cache entries
type ARPTable struct {
	entries map[string]*ARPEntry
	mu      sync.RWMutex
}

// ARPEntry represents an ARP cache entry
type ARPEntry struct {
	IPAddr     net.IP
	HWAddr     net.HardwareAddr
	LastUpdate time.Time
	State      ARPState
}

// ARPState represents the state of an ARP entry
type ARPState int

const (
	ARPStateIncomplete ARPState = iota
	ARPStateReachable
	ARPStateStale
)

// IPLayer handles IP packet processing
type IPLayer struct {
	fragments map[uint16]*IPFragment
	mu        sync.RWMutex
}

// IPFragment represents an IP fragment
type IPFragment struct {
	ID        uint16
	Fragments [][]byte
	TotalSize int
	Received  int
}

// TCPLayer handles TCP connection management
type TCPLayer struct {
	connections map[string]*TCPConnection
	listeners   map[uint16]*TCPListener
	mu          sync.RWMutex
}

// TCPConnection represents a TCP connection
type TCPConnection struct {
	LocalAddr  *net.TCPAddr
	RemoteAddr *net.TCPAddr
	State      TCPState
	SeqNum     uint32
	AckNum     uint32
	Window     uint16
	mu         sync.RWMutex
}

// TCPState represents TCP connection state
type TCPState int

const (
	TCPStateClosed TCPState = iota
	TCPStateListen
	TCPStateSynSent
	TCPStateSynReceived
	TCPStateEstablished
	TCPStateFinWait1
	TCPStateFinWait2
	TCPStateCloseWait
	TCPStateClosing
	TCPStateLastAck
	TCPStateTimeWait
)

// TCPListener represents a TCP listener
type TCPListener struct {
	Port      uint16
	Backlog   int
	AcceptQueue []*TCPConnection
	mu        sync.RWMutex
}

// NewUserSpaceStack creates a new user-space network stack
func NewUserSpaceStack(ifaceName string, ipAddr net.IP, netmask net.IPMask) *UserSpaceStack {
	return &UserSpaceStack{
		iface: &TAPInterface{
			name:    ifaceName,
			mtu:     1500,
			ipAddr:  ipAddr,
			netmask: netmask,
		},
		arpTable: NewARPTable(),
		ipLayer:  NewIPLayer(),
		tcpLayer: NewTCPLayer(),
		routingTable: NewRoutingTable(),
	}
}

// NewARPTable creates a new ARP table
func NewARPTable() *ARPTable {
	return &ARPTable{
		entries: make(map[string]*ARPEntry),
	}
}

// AddEntry adds an ARP entry
func (at *ARPTable) AddEntry(ipAddr net.IP, hwAddr net.HardwareAddr) {
	at.mu.Lock()
	defer at.mu.Unlock()

	at.entries[ipAddr.String()] = &ARPEntry{
		IPAddr:     ipAddr,
		HWAddr:     hwAddr,
		LastUpdate: time.Now(),
		State:      ARPStateReachable,
	}
}

// Lookup looks up a hardware address for an IP address
func (at *ARPTable) Lookup(ipAddr net.IP) (net.HardwareAddr, bool) {
	at.mu.RLock()
	defer at.mu.RUnlock()

	entry, exists := at.entries[ipAddr.String()]
	if !exists {
		return nil, false
	}

	return entry.HWAddr, true
}

// NewIPLayer creates a new IP layer
func NewIPLayer() *IPLayer {
	return &IPLayer{
		fragments: make(map[uint16]*IPFragment),
	}
}

// ProcessPacket processes an IP packet
func (ipl *IPLayer) ProcessPacket(packet []byte) ([]byte, error) {
	if len(packet) < 20 {
		return nil, fmt.Errorf("packet too short")
	}

	// Extract IP header
	version := packet[0] >> 4
	if version != 4 {
		return nil, fmt.Errorf("unsupported IP version: %d", version)
	}

	headerLen := int(packet[0]&0x0F) * 4
	totalLen := int(binary.BigEndian.Uint16(packet[2:4]))

	if len(packet) < totalLen {
		return nil, fmt.Errorf("incomplete packet")
	}

	// Check for fragmentation
	flagsOffset := binary.BigEndian.Uint16(packet[6:8])
	moreFragments := (flagsOffset & 0x2000) != 0
	fragmentOffset := (flagsOffset & 0x1FFF) * 8

	if moreFragments || fragmentOffset > 0 {
		// Handle fragmented packet
		return ipl.handleFragment(packet)
	}

	// Return payload
	return packet[headerLen:totalLen], nil
}

func (ipl *IPLayer) handleFragment(packet []byte) ([]byte, error) {
	id := binary.BigEndian.Uint16(packet[4:6])

	ipl.mu.Lock()
	defer ipl.mu.Unlock()

	fragment, exists := ipl.fragments[id]
	if !exists {
		fragment = &IPFragment{
			ID:        id,
			Fragments: make([][]byte, 0),
		}
		ipl.fragments[id] = fragment
	}

	fragment.Fragments = append(fragment.Fragments, packet)

	// Check if all fragments received
	// Simplified - in production would need proper fragment tracking

	return nil, fmt.Errorf("fragmented packet - not yet reassembled")
}

// NewTCPLayer creates a new TCP layer
func NewTCPLayer() *TCPLayer {
	return &TCPLayer{
		connections: make(map[string]*TCPConnection),
		listeners:   make(map[uint16]*TCPListener),
	}
}

// Connect initiates a TCP connection
func (tcpl *TCPLayer) Connect(localAddr, remoteAddr *net.TCPAddr) (*TCPConnection, error) {
	tcpl.mu.Lock()
	defer tcpl.mu.Unlock()

	connKey := fmt.Sprintf("%s-%s", localAddr.String(), remoteAddr.String())

	conn := &TCPConnection{
		LocalAddr:  localAddr,
		RemoteAddr: remoteAddr,
		State:      TCPStateSynSent,
		SeqNum:     uint32(time.Now().UnixNano() & 0xFFFFFFFF),
		Window:     65535,
	}

	tcpl.connections[connKey] = conn

	return conn, nil
}

// Listen creates a TCP listener
func (tcpl *TCPLayer) Listen(port uint16, backlog int) (*TCPListener, error) {
	tcpl.mu.Lock()
	defer tcpl.mu.Unlock()

	if _, exists := tcpl.listeners[port]; exists {
		return nil, fmt.Errorf("port %d already in use", port)
	}

	listener := &TCPListener{
		Port:        port,
		Backlog:     backlog,
		AcceptQueue: make([]*TCPConnection, 0, backlog),
	}

	tcpl.listeners[port] = listener

	return listener, nil
}

// RoutingTable manages routing entries
type RoutingTable struct {
	routes []*RouteEntry
	mu     sync.RWMutex
}

// RouteEntry represents a routing table entry
type RouteEntry struct {
	Destination *net.IPNet
	Gateway     net.IP
	Interface   string
	Metric      int
	Timestamp   time.Time
}

// NewRoutingTable creates a new routing table
func NewRoutingTable() *RoutingTable {
	return &RoutingTable{
		routes: make([]*RouteEntry, 0),
	}
}

// AddRoute adds a route to the routing table
func (rt *RoutingTable) AddRoute(destination *net.IPNet, gateway net.IP, iface string, metric int) {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	route := &RouteEntry{
		Destination: destination,
		Gateway:     gateway,
		Interface:   iface,
		Metric:      metric,
		Timestamp:   time.Now(),
	}

	rt.routes = append(rt.routes, route)
}

// Lookup finds the best route for a destination IP
func (rt *RoutingTable) Lookup(destIP net.IP) (*RouteEntry, error) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()

	var bestRoute *RouteEntry
	var bestPrefixLen int = -1

	for _, route := range rt.routes {
		if route.Destination.Contains(destIP) {
			ones, _ := route.Destination.Mask.Size()
			if ones > bestPrefixLen {
				bestPrefixLen = ones
				bestRoute = route
			}
		}
	}

	if bestRoute == nil {
		return nil, fmt.Errorf("no route to host")
	}

	return bestRoute, nil
}

// DeleteRoute removes a route from the routing table
func (rt *RoutingTable) DeleteRoute(destination *net.IPNet) error {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	for i, route := range rt.routes {
		if route.Destination.String() == destination.String() {
			rt.routes = append(rt.routes[:i], rt.routes[i+1:]...)
			return nil
		}
	}

	return fmt.Errorf("route not found")
}

// CNIPlugin implements a Container Network Interface plugin
type CNIPlugin struct {
	name       string
	version    string
	bridge     string
	ipam       *IPAM
	mu         sync.RWMutex
}

// IPAM implements IP Address Management
type IPAM struct {
	subnet    *net.IPNet
	gateway   net.IP
	allocated map[string]net.IP
	mu        sync.RWMutex
}

// NewCNIPlugin creates a new CNI plugin
func NewCNIPlugin(name, version, bridge string, subnet *net.IPNet, gateway net.IP) *CNIPlugin {
	return &CNIPlugin{
		name:    name,
		version: version,
		bridge:  bridge,
		ipam:    NewIPAM(subnet, gateway),
	}
}

// NewIPAM creates a new IPAM
func NewIPAM(subnet *net.IPNet, gateway net.IP) *IPAM {
	return &IPAM{
		subnet:    subnet,
		gateway:   gateway,
		allocated: make(map[string]net.IP),
	}
}

// AllocateIP allocates an IP address
func (ipam *IPAM) AllocateIP(containerID string) (net.IP, error) {
	ipam.mu.Lock()
	defer ipam.mu.Unlock()

	// Check if already allocated
	if ip, exists := ipam.allocated[containerID]; exists {
		return ip, nil
	}

	// Find next available IP
	ip := ipam.subnet.IP
	for {
		ip = nextIP(ip)
		if !ipam.subnet.Contains(ip) {
			return nil, fmt.Errorf("no available IPs in subnet")
		}

		// Check if IP is already allocated
		allocated := false
		for _, allocatedIP := range ipam.allocated {
			if allocatedIP.Equal(ip) {
				allocated = true
				break
			}
		}

		if !allocated && !ip.Equal(ipam.gateway) {
			ipam.allocated[containerID] = ip
			return ip, nil
		}
	}
}

// ReleaseIP releases an allocated IP address
func (ipam *IPAM) ReleaseIP(containerID string) error {
	ipam.mu.Lock()
	defer ipam.mu.Unlock()

	if _, exists := ipam.allocated[containerID]; !exists {
		return fmt.Errorf("IP not allocated for container %s", containerID)
	}

	delete(ipam.allocated, containerID)
	return nil
}

func nextIP(ip net.IP) net.IP {
	next := make(net.IP, len(ip))
	copy(next, ip)

	for i := len(next) - 1; i >= 0; i-- {
		next[i]++
		if next[i] > 0 {
			break
		}
	}

	return next
}

// AddContainer adds a container to the network
func (cni *CNIPlugin) AddContainer(containerID, netns string) (*CNIResult, error) {
	cni.mu.Lock()
	defer cni.mu.Unlock()

	// Allocate IP
	ip, err := cni.ipam.AllocateIP(containerID)
	if err != nil {
		return nil, err
	}

	result := &CNIResult{
		IP:      ip,
		Gateway: cni.ipam.gateway,
		Subnet:  cni.ipam.subnet,
	}

	return result, nil
}

// CNIResult represents the result of CNI operations
type CNIResult struct {
	IP      net.IP
	Gateway net.IP
	Subnet  *net.IPNet
}

// DeleteContainer removes a container from the network
func (cni *CNIPlugin) DeleteContainer(containerID string) error {
	cni.mu.Lock()
	defer cni.mu.Unlock()

	return cni.ipam.ReleaseIP(containerID)
}
