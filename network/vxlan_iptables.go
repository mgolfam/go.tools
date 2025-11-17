package network

import (
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Task 4: Build a VXLAN overlay network implementation (encapsulation + multicast)
// Task 5: Write a Go-based system for dynamic IPTables modifications with atomic commits
// Task 6: Implement a hypervisor-like network switch using TAP/FDB bridging logic
// Task 7: Build a Go tool that inspects and manipulates Linux conntrack tables

// VXLANTunnel implements VXLAN overlay networking
type VXLANTunnel struct {
	vni          uint32
	vtepIP       net.IP
	multicastIP  net.IP
	port         int
	fdb          *ForwardingDatabase
	encapPackets uint64
	decapPackets uint64
	mu           sync.RWMutex
}

// ForwardingDatabase maintains MAC-to-VTEP mappings
type ForwardingDatabase struct {
	entries map[string]*FDBEntry
	mu      sync.RWMutex
}

// FDBEntry represents an FDB entry
type FDBEntry struct {
	MACAddr    net.HardwareAddr
	VTEP       net.IP
	VNI        uint32
	LastUpdate time.Time
}

// NewVXLANTunnel creates a new VXLAN tunnel
func NewVXLANTunnel(vni uint32, vtepIP, multicastIP net.IP, port int) *VXLANTunnel {
	return &VXLANTunnel{
		vni:         vni,
		vtepIP:      vtepIP,
		multicastIP: multicastIP,
		port:        port,
		fdb:         NewForwardingDatabase(),
	}
}

// NewForwardingDatabase creates a new forwarding database
func NewForwardingDatabase() *ForwardingDatabase {
	return &ForwardingDatabase{
		entries: make(map[string]*FDBEntry),
	}
}

// AddEntry adds an FDB entry
func (fdb *ForwardingDatabase) AddEntry(macAddr net.HardwareAddr, vtep net.IP, vni uint32) {
	fdb.mu.Lock()
	defer fdb.mu.Unlock()

	fdb.entries[macAddr.String()] = &FDBEntry{
		MACAddr:    macAddr,
		VTEP:       vtep,
		VNI:        vni,
		LastUpdate: time.Now(),
	}
}

// Lookup looks up a VTEP for a MAC address
func (fdb *ForwardingDatabase) Lookup(macAddr net.HardwareAddr) (net.IP, bool) {
	fdb.mu.RLock()
	defer fdb.mu.RUnlock()

	entry, exists := fdb.entries[macAddr.String()]
	if !exists {
		return nil, false
	}

	return entry.VTEP, true
}

// EncapsulatePacket encapsulates a packet in VXLAN
func (vt *VXLANTunnel) EncapsulatePacket(payload []byte, destMAC net.HardwareAddr) ([]byte, error) {
	// VXLAN header: 8 bytes
	// Flags (1 byte) | Reserved (3 bytes) | VNI (3 bytes) | Reserved (1 byte)
	vxlanHeader := make([]byte, 8)
	vxlanHeader[0] = 0x08 // I flag set
	binary.BigEndian.PutUint32(vxlanHeader[4:8], vt.vni<<8)

	// UDP header: 8 bytes
	udpHeader := make([]byte, 8)
	binary.BigEndian.PutUint16(udpHeader[0:2], uint16(vt.port))   // Source port
	binary.BigEndian.PutUint16(udpHeader[2:4], uint16(vt.port))   // Dest port
	binary.BigEndian.PutUint16(udpHeader[4:6], uint16(len(vxlanHeader)+len(payload)+8))

	// Combine headers and payload
	packet := append(udpHeader, vxlanHeader...)
	packet = append(packet, payload...)

	atomic.AddUint64(&vt.encapPackets, 1)

	return packet, nil
}

// DecapsulatePacket decapsulates a VXLAN packet
func (vt *VXLANTunnel) DecapsulatePacket(packet []byte) ([]byte, error) {
	if len(packet) < 16 {
		return nil, fmt.Errorf("packet too short for VXLAN")
	}

	// Skip UDP header (8 bytes)
	vxlanPacket := packet[8:]

	// Verify VXLAN header
	if vxlanPacket[0]&0x08 == 0 {
		return nil, fmt.Errorf("invalid VXLAN packet")
	}

	// Extract VNI
	vni := binary.BigEndian.Uint32(vxlanPacket[4:8]) >> 8
	if vni != vt.vni {
		return nil, fmt.Errorf("VNI mismatch: expected %d, got %d", vt.vni, vni)
	}

	atomic.AddUint64(&vt.decapPackets, 1)

	// Return inner payload
	return vxlanPacket[8:], nil
}

// IPTablesManager manages IPTables rules with atomic commits
type IPTablesManager struct {
	tables   map[string]*IPTable
	pending  []*IPTablesRule
	mu       sync.RWMutex
}

// IPTable represents an IPTables table
type IPTable struct {
	Name   string
	Chains map[string]*Chain
}

// Chain represents an IPTables chain
type Chain struct {
	Name   string
	Policy ChainPolicy
	Rules  []*IPTablesRule
}

// ChainPolicy represents the default policy
type ChainPolicy string

const (
	PolicyAccept ChainPolicy = "ACCEPT"
	PolicyDrop   ChainPolicy = "DROP"
	PolicyReject ChainPolicy = "REJECT"
)

// IPTablesRule represents an IPTables rule
type IPTablesRule struct {
	Table       string
	Chain       string
	Protocol    string
	Source      *net.IPNet
	Destination *net.IPNet
	SourcePort  uint16
	DestPort    uint16
	Action      string
	Comment     string
}

// NewIPTablesManager creates a new IPTables manager
func NewIPTablesManager() *IPTablesManager {
	return &IPTablesManager{
		tables:  make(map[string]*IPTable),
		pending: make([]*IPTablesRule, 0),
	}
}

// BeginTransaction starts a new transaction
func (ipt *IPTablesManager) BeginTransaction() {
	ipt.mu.Lock()
	defer ipt.mu.Unlock()

	ipt.pending = make([]*IPTablesRule, 0)
}

// AddRule adds a rule to the pending transaction
func (ipt *IPTablesManager) AddRule(rule *IPTablesRule) {
	ipt.mu.Lock()
	defer ipt.mu.Unlock()

	ipt.pending = append(ipt.pending, rule)
}

// Commit commits the transaction atomically
func (ipt *IPTablesManager) Commit() error {
	ipt.mu.Lock()
	defer ipt.mu.Unlock()

	// Apply all pending rules
	for _, rule := range ipt.pending {
		table, exists := ipt.tables[rule.Table]
		if !exists {
			table = &IPTable{
				Name:   rule.Table,
				Chains: make(map[string]*Chain),
			}
			ipt.tables[rule.Table] = table
		}

		chain, exists := table.Chains[rule.Chain]
		if !exists {
			chain = &Chain{
				Name:   rule.Chain,
				Policy: PolicyAccept,
				Rules:  make([]*IPTablesRule, 0),
			}
			table.Chains[rule.Chain] = chain
		}

		chain.Rules = append(chain.Rules, rule)
	}

	ipt.pending = nil

	return nil
}

// Rollback rolls back the pending transaction
func (ipt *IPTablesManager) Rollback() {
	ipt.mu.Lock()
	defer ipt.mu.Unlock()

	ipt.pending = nil
}

// ConntrackTable manages connection tracking entries
type ConntrackTable struct {
	entries map[string]*ConntrackEntry
	mu      sync.RWMutex
}

// ConntrackEntry represents a connection tracking entry
type ConntrackEntry struct {
	Protocol     string
	SourceIP     net.IP
	DestIP       net.IP
	SourcePort   uint16
	DestPort     uint16
	State        ConntrackState
	Timeout      time.Duration
	Packets      uint64
	Bytes        uint64
	LastActivity time.Time
}

// ConntrackState represents connection state
type ConntrackState string

const (
	ConntrackStateNew         ConntrackState = "NEW"
	ConntrackStateEstablished ConntrackState = "ESTABLISHED"
	ConntrackStateRelated     ConntrackState = "RELATED"
	ConntrackStateInvalid     ConntrackState = "INVALID"
)

// NewConntrackTable creates a new conntrack table
func NewConntrackTable() *ConntrackTable {
	return &ConntrackTable{
		entries: make(map[string]*ConntrackEntry),
	}
}

// AddEntry adds a conntrack entry
func (ct *ConntrackTable) AddEntry(entry *ConntrackEntry) {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	key := fmt.Sprintf("%s:%s:%d->%s:%d",
		entry.Protocol,
		entry.SourceIP.String(),
		entry.SourcePort,
		entry.DestIP.String(),
		entry.DestPort)

	ct.entries[key] = entry
}

// Lookup looks up a conntrack entry
func (ct *ConntrackTable) Lookup(protocol string, srcIP net.IP, srcPort uint16, dstIP net.IP, dstPort uint16) (*ConntrackEntry, bool) {
	ct.mu.RLock()
	defer ct.mu.RUnlock()

	key := fmt.Sprintf("%s:%s:%d->%s:%d",
		protocol,
		srcIP.String(),
		srcPort,
		dstIP.String(),
		dstPort)

	entry, exists := ct.entries[key]
	return entry, exists
}

// DeleteEntry deletes a conntrack entry
func (ct *ConntrackTable) DeleteEntry(protocol string, srcIP net.IP, srcPort uint16, dstIP net.IP, dstPort uint16) error {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	key := fmt.Sprintf("%s:%s:%d->%s:%d",
		protocol,
		srcIP.String(),
		srcPort,
		dstIP.String(),
		dstPort)

	if _, exists := ct.entries[key]; !exists {
		return fmt.Errorf("entry not found")
	}

	delete(ct.entries, key)
	return nil
}

// PruneExpired removes expired entries
func (ct *ConntrackTable) PruneExpired() int {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	pruned := 0
	now := time.Now()

	for key, entry := range ct.entries {
		if now.Sub(entry.LastActivity) > entry.Timeout {
			delete(ct.entries, key)
			pruned++
		}
	}

	return pruned
}

// VirtualSwitch implements a hypervisor-like network switch
type VirtualSwitch struct {
	name       string
	ports      map[string]*SwitchPort
	macTable   map[string]string // MAC -> Port mapping
	vlanConfig map[uint16]*VLAN
	mu         sync.RWMutex
}

// SwitchPort represents a virtual switch port
type SwitchPort struct {
	Name       string
	VLAN       uint16
	Mode       PortMode
	TrunkVLANs []uint16
	RxPackets  uint64
	TxPackets  uint64
}

// PortMode represents switch port mode
type PortMode string

const (
	PortModeAccess PortMode = "access"
	PortModeTrunk  PortMode = "trunk"
)

// VLAN represents a VLAN configuration
type VLAN struct {
	ID   uint16
	Name string
}

// NewVirtualSwitch creates a new virtual switch
func NewVirtualSwitch(name string) *VirtualSwitch {
	return &VirtualSwitch{
		name:       name,
		ports:      make(map[string]*SwitchPort),
		macTable:   make(map[string]string),
		vlanConfig: make(map[uint16]*VLAN),
	}
}

// AddPort adds a port to the switch
func (vs *VirtualSwitch) AddPort(portName string, vlan uint16, mode PortMode) error {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	if _, exists := vs.ports[portName]; exists {
		return fmt.Errorf("port %s already exists", portName)
	}

	vs.ports[portName] = &SwitchPort{
		Name: portName,
		VLAN: vlan,
		Mode: mode,
	}

	return nil
}

// LearnMAC learns a MAC address on a port
func (vs *VirtualSwitch) LearnMAC(macAddr net.HardwareAddr, portName string) {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	vs.macTable[macAddr.String()] = portName
}

// ForwardFrame forwards an Ethernet frame
func (vs *VirtualSwitch) ForwardFrame(frame []byte, inPort string) error {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	if len(frame) < 14 {
		return fmt.Errorf("frame too short")
	}

	// Extract destination MAC
	destMAC := net.HardwareAddr(frame[0:6])

	// Look up destination port
	outPort, exists := vs.macTable[destMAC.String()]
	if !exists {
		// Flood to all ports except input port
		return vs.flood(frame, inPort)
	}

	// Forward to specific port
	if port, exists := vs.ports[outPort]; exists {
		atomic.AddUint64(&port.TxPackets, 1)
	}

	return nil
}

func (vs *VirtualSwitch) flood(frame []byte, inPort string) error {
	for portName, port := range vs.ports {
		if portName != inPort {
			atomic.AddUint64(&port.TxPackets, 1)
		}
	}

	return nil
}
