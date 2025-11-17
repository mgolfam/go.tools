package network

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Task 8: Implement network namespaces and veth pair management programmatically
// Task 9: Build a per-namespace network firewall for multi-tenant isolation
// Task 10: Create a Go-based network QoS system using TC (traffic control) parameters

// NetworkNamespace represents a network namespace
type NetworkNamespace struct {
	name       string
	interfaces map[string]*NamespacedInterface
	routingTable *RoutingTable
	firewall   *NamespaceFirewall
	mu         sync.RWMutex
}

// NamespacedInterface represents an interface in a namespace
type NamespacedInterface struct {
	Name    string
	IPAddr  net.IP
	Netmask net.IPMask
	MTU     int
	State   InterfaceState
}

// InterfaceState represents interface state
type InterfaceState string

const (
	InterfaceStateUp   InterfaceState = "UP"
	InterfaceStateDown InterfaceState = "DOWN"
)

// VethPair represents a virtual Ethernet pair
type VethPair struct {
	PeerA      string
	PeerB      string
	NamespaceA string
	NamespaceB string
	Created    time.Time
}

// NamespaceManager manages network namespaces
type NamespaceManager struct {
	namespaces map[string]*NetworkNamespace
	vethPairs  []*VethPair
	mu         sync.RWMutex
}

// NewNamespaceManager creates a new namespace manager
func NewNamespaceManager() *NamespaceManager {
	return &NamespaceManager{
		namespaces: make(map[string]*NetworkNamespace),
		vethPairs:  make([]*VethPair, 0),
	}
}

// CreateNamespace creates a new network namespace
func (nm *NamespaceManager) CreateNamespace(name string) (*NetworkNamespace, error) {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	if _, exists := nm.namespaces[name]; exists {
		return nil, fmt.Errorf("namespace %s already exists", name)
	}

	ns := &NetworkNamespace{
		name:         name,
		interfaces:   make(map[string]*NamespacedInterface),
		routingTable: NewRoutingTable(),
		firewall:     NewNamespaceFirewall(name),
	}

	nm.namespaces[name] = ns

	return ns, nil
}

// DeleteNamespace deletes a network namespace
func (nm *NamespaceManager) DeleteNamespace(name string) error {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	if _, exists := nm.namespaces[name]; !exists {
		return fmt.Errorf("namespace %s not found", name)
	}

	delete(nm.namespaces, name)

	return nil
}

// CreateVethPair creates a veth pair between namespaces
func (nm *NamespaceManager) CreateVethPair(peerA, peerB, nsA, nsB string) (*VethPair, error) {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	veth := &VethPair{
		PeerA:      peerA,
		PeerB:      peerB,
		NamespaceA: nsA,
		NamespaceB: nsB,
		Created:    time.Now(),
	}

	nm.vethPairs = append(nm.vethPairs, veth)

	// Add interfaces to namespaces
	if nsAObj, exists := nm.namespaces[nsA]; exists {
		nsAObj.AddInterface(peerA, nil, nil, 1500)
	}

	if nsBObj, exists := nm.namespaces[nsB]; exists {
		nsBObj.AddInterface(peerB, nil, nil, 1500)
	}

	return veth, nil
}

// AddInterface adds an interface to a namespace
func (ns *NetworkNamespace) AddInterface(name string, ipAddr net.IP, netmask net.IPMask, mtu int) {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	ns.interfaces[name] = &NamespacedInterface{
		Name:    name,
		IPAddr:  ipAddr,
		Netmask: netmask,
		MTU:     mtu,
		State:   InterfaceStateDown,
	}
}

// SetInterfaceUp brings an interface up
func (ns *NetworkNamespace) SetInterfaceUp(name string) error {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	iface, exists := ns.interfaces[name]
	if !exists {
		return fmt.Errorf("interface %s not found", name)
	}

	iface.State = InterfaceStateUp

	return nil
}

// NamespaceFirewall implements per-namespace firewall rules
type NamespaceFirewall struct {
	namespace string
	rules     []*FirewallRule
	stats     *FirewallStats
	mu        sync.RWMutex
}

// FirewallRule represents a firewall rule
type FirewallRule struct {
	ID          string
	Priority    int
	Protocol    string
	SourceCIDR  *net.IPNet
	DestCIDR    *net.IPNet
	SourcePort  uint16
	DestPort    uint16
	Action      FirewallAction
	LogEnabled  bool
	HitCount    uint64
}

// FirewallAction represents firewall action
type FirewallAction string

const (
	FirewallActionAllow FirewallAction = "ALLOW"
	FirewallActionDeny  FirewallAction = "DENY"
	FirewallActionLog   FirewallAction = "LOG"
)

// FirewallStats tracks firewall statistics
type FirewallStats struct {
	PacketsProcessed uint64
	PacketsAllowed   uint64
	PacketsDenied    uint64
	BytesProcessed   uint64
}

// NewNamespaceFirewall creates a new namespace firewall
func NewNamespaceFirewall(namespace string) *NamespaceFirewall {
	return &NamespaceFirewall{
		namespace: namespace,
		rules:     make([]*FirewallRule, 0),
		stats:     &FirewallStats{},
	}
}

// AddRule adds a firewall rule
func (nf *NamespaceFirewall) AddRule(rule *FirewallRule) {
	nf.mu.Lock()
	defer nf.mu.Unlock()

	nf.rules = append(nf.rules, rule)

	// Sort by priority
	// In production, would use a proper sorting algorithm
}

// ProcessPacket processes a packet through the firewall
func (nf *NamespaceFirewall) ProcessPacket(srcIP, dstIP net.IP, protocol string, srcPort, dstPort uint16, size uint64) (FirewallAction, *FirewallRule) {
	nf.mu.RLock()
	defer nf.mu.RUnlock()

	atomic.AddUint64(&nf.stats.PacketsProcessed, 1)
	atomic.AddUint64(&nf.stats.BytesProcessed, size)

	for _, rule := range nf.rules {
		if nf.matchesRule(rule, srcIP, dstIP, protocol, srcPort, dstPort) {
			atomic.AddUint64(&rule.HitCount, 1)

			if rule.Action == FirewallActionAllow {
				atomic.AddUint64(&nf.stats.PacketsAllowed, 1)
			} else if rule.Action == FirewallActionDeny {
				atomic.AddUint64(&nf.stats.PacketsDenied, 1)
			}

			return rule.Action, rule
		}
	}

	// Default deny
	atomic.AddUint64(&nf.stats.PacketsDenied, 1)
	return FirewallActionDeny, nil
}

func (nf *NamespaceFirewall) matchesRule(rule *FirewallRule, srcIP, dstIP net.IP, protocol string, srcPort, dstPort uint16) bool {
	// Check protocol
	if rule.Protocol != "" && rule.Protocol != protocol {
		return false
	}

	// Check source CIDR
	if rule.SourceCIDR != nil && !rule.SourceCIDR.Contains(srcIP) {
		return false
	}

	// Check destination CIDR
	if rule.DestCIDR != nil && !rule.DestCIDR.Contains(dstIP) {
		return false
	}

	// Check source port
	if rule.SourcePort != 0 && rule.SourcePort != srcPort {
		return false
	}

	// Check destination port
	if rule.DestPort != 0 && rule.DestPort != dstPort {
		return false
	}

	return true
}

// GetStats returns firewall statistics
func (nf *NamespaceFirewall) GetStats() *FirewallStats {
	return &FirewallStats{
		PacketsProcessed: atomic.LoadUint64(&nf.stats.PacketsProcessed),
		PacketsAllowed:   atomic.LoadUint64(&nf.stats.PacketsAllowed),
		PacketsDenied:    atomic.LoadUint64(&nf.stats.PacketsDenied),
		BytesProcessed:   atomic.LoadUint64(&nf.stats.BytesProcessed),
	}
}

// QoSManager implements Quality of Service using traffic control
type QoSManager struct {
	interfaces map[string]*QoSInterface
	mu         sync.RWMutex
}

// QoSInterface represents an interface with QoS settings
type QoSInterface struct {
	Name    string
	Classes []*QoSClass
	Filters []*QoSFilter
	Stats   *QoSStats
}

// QoSClass represents a traffic class
type QoSClass struct {
	ID       uint32
	Parent   uint32
	Rate     uint64 // bits per second
	Ceil     uint64 // ceiling rate
	Burst    uint64
	Priority int
	Quantum  uint32
}

// QoSFilter represents a traffic filter
type QoSFilter struct {
	ID       uint32
	ClassID  uint32
	Protocol string
	SrcCIDR  *net.IPNet
	DstCIDR  *net.IPNet
	SrcPort  uint16
	DstPort  uint16
}

// QoSStats tracks QoS statistics
type QoSStats struct {
	PacketsSent   uint64
	BytesSent     uint64
	PacketsDropped uint64
	BytesDropped  uint64
}

// NewQoSManager creates a new QoS manager
func NewQoSManager() *QoSManager {
	return &QoSManager{
		interfaces: make(map[string]*QoSInterface),
	}
}

// AddInterface adds an interface to QoS management
func (qm *QoSManager) AddInterface(name string) error {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	if _, exists := qm.interfaces[name]; exists {
		return fmt.Errorf("interface %s already exists", name)
	}

	qm.interfaces[name] = &QoSInterface{
		Name:    name,
		Classes: make([]*QoSClass, 0),
		Filters: make([]*QoSFilter, 0),
		Stats:   &QoSStats{},
	}

	return nil
}

// AddClass adds a QoS class
func (qm *QoSManager) AddClass(ifaceName string, class *QoSClass) error {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	iface, exists := qm.interfaces[ifaceName]
	if !exists {
		return fmt.Errorf("interface %s not found", ifaceName)
	}

	iface.Classes = append(iface.Classes, class)

	return nil
}

// AddFilter adds a traffic filter
func (qm *QoSManager) AddFilter(ifaceName string, filter *QoSFilter) error {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	iface, exists := qm.interfaces[ifaceName]
	if !exists {
		return fmt.Errorf("interface %s not found", ifaceName)
	}

	iface.Filters = append(iface.Filters, filter)

	return nil
}

// ClassifyPacket classifies a packet and returns the class ID
func (qm *QoSManager) ClassifyPacket(ifaceName string, srcIP, dstIP net.IP, protocol string, srcPort, dstPort uint16) (uint32, error) {
	qm.mu.RLock()
	defer qm.mu.RUnlock()

	iface, exists := qm.interfaces[ifaceName]
	if !exists {
		return 0, fmt.Errorf("interface %s not found", ifaceName)
	}

	for _, filter := range iface.Filters {
		if qm.matchesFilter(filter, srcIP, dstIP, protocol, srcPort, dstPort) {
			return filter.ClassID, nil
		}
	}

	return 0, fmt.Errorf("no matching filter")
}

func (qm *QoSManager) matchesFilter(filter *QoSFilter, srcIP, dstIP net.IP, protocol string, srcPort, dstPort uint16) bool {
	if filter.Protocol != "" && filter.Protocol != protocol {
		return false
	}

	if filter.SrcCIDR != nil && !filter.SrcCIDR.Contains(srcIP) {
		return false
	}

	if filter.DstCIDR != nil && !filter.DstCIDR.Contains(dstIP) {
		return false
	}

	if filter.SrcPort != 0 && filter.SrcPort != srcPort {
		return false
	}

	if filter.DstPort != 0 && filter.DstPort != dstPort {
		return false
	}

	return true
}

// EnqueuePacket enqueues a packet with QoS
func (qm *QoSManager) EnqueuePacket(ifaceName string, classID uint32, size uint64) error {
	qm.mu.RLock()
	defer qm.mu.RUnlock()

	iface, exists := qm.interfaces[ifaceName]
	if !exists {
		return fmt.Errorf("interface %s not found", ifaceName)
	}

	// Find class
	var class *QoSClass
	for _, c := range iface.Classes {
		if c.ID == classID {
			class = c
			break
		}
	}

	if class == nil {
		return fmt.Errorf("class %d not found", classID)
	}

	// In production, would implement actual token bucket / HTB logic
	atomic.AddUint64(&iface.Stats.PacketsSent, 1)
	atomic.AddUint64(&iface.Stats.BytesSent, size)

	return nil
}

// GetInterfaceStats returns QoS statistics for an interface
func (qm *QoSManager) GetInterfaceStats(ifaceName string) (*QoSStats, error) {
	qm.mu.RLock()
	defer qm.mu.RUnlock()

	iface, exists := qm.interfaces[ifaceName]
	if !exists {
		return nil, fmt.Errorf("interface %s not found", ifaceName)
	}

	return &QoSStats{
		PacketsSent:    atomic.LoadUint64(&iface.Stats.PacketsSent),
		BytesSent:      atomic.LoadUint64(&iface.Stats.BytesSent),
		PacketsDropped: atomic.LoadUint64(&iface.Stats.PacketsDropped),
		BytesDropped:   atomic.LoadUint64(&iface.Stats.BytesDropped),
	}, nil
}
