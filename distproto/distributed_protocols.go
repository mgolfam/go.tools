package distproto

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Task 21: Raft consensus implementation
type RaftState int

const (
	Follower RaftState = iota
	Candidate
	Leader
)

type LogEntry struct {
	Term    int
	Index   int
	Command []byte
}

type RaftNode struct {
	id          string
	state       RaftState
	currentTerm int
	votedFor    string
	log         []LogEntry
	commitIndex int
	lastApplied int
	peers       []string
	mu          sync.RWMutex
	votes       atomic.Int32
}

func NewRaftNode(id string, peers []string) *RaftNode {
	return &RaftNode{
		id:    id,
		state: Follower,
		log:   make([]LogEntry, 0),
		peers: peers,
	}
}

func (rn *RaftNode) RequestVote(term int, candidateID string) bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if term > rn.currentTerm {
		rn.currentTerm = term
		rn.votedFor = candidateID
		return true
	}

	return false
}

func (rn *RaftNode) AppendEntries(term int, leaderId string, entries []LogEntry) bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if term >= rn.currentTerm {
		rn.currentTerm = term
		rn.state = Follower
		rn.log = append(rn.log, entries...)
		return true
	}

	return false
}

func (rn *RaftNode) StartElection() {
	rn.mu.Lock()
	rn.state = Candidate
	rn.currentTerm++
	rn.votedFor = rn.id
	rn.votes.Store(1)
	rn.mu.Unlock()

	// Request votes from peers (simplified)
	for range rn.peers {
		// In production, send RPCs to peers
		rn.votes.Add(1)
	}

	if int(rn.votes.Load()) > len(rn.peers)/2 {
		rn.mu.Lock()
		rn.state = Leader
		rn.mu.Unlock()
	}
}

func (rn *RaftNode) GetState() RaftState {
	rn.mu.RLock()
	defer rn.mu.RUnlock()
	return rn.state
}

// Task 22: Distributed KV store with quorum
type KVStore struct {
	data    map[string][]byte
	version map[string]int
	nodes   []string
	quorum  int
	mu      sync.RWMutex
}

func NewKVStore(nodes []string, quorum int) *KVStore {
	return &KVStore{
		data:    make(map[string][]byte),
		version: make(map[string]int),
		nodes:   nodes,
		quorum:  quorum,
	}
}

func (kvs *KVStore) Put(key string, value []byte) error {
	kvs.mu.Lock()
	defer kvs.mu.Unlock()

	kvs.data[key] = value
	kvs.version[key]++

	// In production, replicate to quorum nodes
	return nil
}

func (kvs *KVStore) Get(key string) ([]byte, error) {
	kvs.mu.RLock()
	defer kvs.mu.RUnlock()

	if val, exists := kvs.data[key]; exists {
		return val, nil
	}

	return nil, fmt.Errorf("key not found")
}

// Task 23: Custom binary RPC protocol
type RPCMessage struct {
	ID      uint64
	Method  string
	Params  []byte
	IsReply bool
}

type BinaryRPC struct {
	handlers map[string]func([]byte) ([]byte, error)
	pending  sync.Map
	nextID   atomic.Uint64
}

func NewBinaryRPC() *BinaryRPC {
	return &BinaryRPC{
		handlers: make(map[string]func([]byte) ([]byte, error)),
	}
}

func (brpc *BinaryRPC) Register(method string, handler func([]byte) ([]byte, error)) {
	brpc.handlers[method] = handler
}

func (brpc *BinaryRPC) Call(conn net.Conn, method string, params []byte) ([]byte, error) {
	id := brpc.nextID.Add(1)

	msg := RPCMessage{
		ID:     id,
		Method: method,
		Params: params,
	}

	if err := brpc.encodeMessage(conn, &msg); err != nil {
		return nil, err
	}

	// Wait for reply (simplified)
	reply, err := brpc.decodeMessage(conn)
	if err != nil {
		return nil, err
	}

	return reply.Params, nil
}

func (brpc *BinaryRPC) encodeMessage(w net.Conn, msg *RPCMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, uint32(len(data)))

	if _, err := w.Write(header); err != nil {
		return err
	}

	_, err = w.Write(data)
	return err
}

func (brpc *BinaryRPC) decodeMessage(r net.Conn) (*RPCMessage, error) {
	header := make([]byte, 4)
	if _, err := r.Read(header); err != nil {
		return nil, err
	}

	length := binary.BigEndian.Uint32(header)
	data := make([]byte, length)

	if _, err := r.Read(data); err != nil {
		return nil, err
	}

	var msg RPCMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, err
	}

	return &msg, nil
}

// Task 24: Gossip-based membership protocol
type MemberStatus int

const (
	Alive MemberStatus = iota
	Suspected
	Dead
)

type Member struct {
	ID        string
	Address   string
	Status    MemberStatus
	Heartbeat int64
	LastSeen  time.Time
}

type GossipProtocol struct {
	members map[string]*Member
	localID string
	mu      sync.RWMutex
}

func NewGossipProtocol(localID string) *GossipProtocol {
	return &GossipProtocol{
		members: make(map[string]*Member),
		localID: localID,
	}
}

func (gp *GossipProtocol) Join(member *Member) {
	gp.mu.Lock()
	defer gp.mu.Unlock()

	member.Status = Alive
	member.LastSeen = time.Now()
	gp.members[member.ID] = member
}

func (gp *GossipProtocol) Gossip() {
	gp.mu.RLock()
	defer gp.mu.RUnlock()

	// Select random members to gossip with
	for _, member := range gp.members {
		if member.ID != gp.localID && member.Status == Alive {
			// Send gossip message (simplified)
			member.Heartbeat++
			member.LastSeen = time.Now()
		}
	}
}

func (gp *GossipProtocol) DetectFailures(timeout time.Duration) {
	gp.mu.Lock()
	defer gp.mu.Unlock()

	now := time.Now()
	for _, member := range gp.members {
		if now.Sub(member.LastSeen) > timeout {
			if member.Status == Alive {
				member.Status = Suspected
			} else if member.Status == Suspected {
				member.Status = Dead
			}
		}
	}
}

func (gp *GossipProtocol) GetMembers() []*Member {
	gp.mu.RLock()
	defer gp.mu.RUnlock()

	result := make([]*Member, 0, len(gp.members))
	for _, m := range gp.members {
		result = append(result, m)
	}

	return result
}

// Task 25: Distributed rate limiter with consistent hashing
type ConsistentHashRing struct {
	ring    map[uint32]string
	nodes   []string
	replicas int
	mu      sync.RWMutex
}

func NewConsistentHashRing(nodes []string, replicas int) *ConsistentHashRing {
	chr := &ConsistentHashRing{
		ring:    make(map[uint32]string),
		nodes:   nodes,
		replicas: replicas,
	}

	for _, node := range nodes {
		chr.AddNode(node)
	}

	return chr
}

func (chr *ConsistentHashRing) AddNode(node string) {
	chr.mu.Lock()
	defer chr.mu.Unlock()

	for i := 0; i < chr.replicas; i++ {
		hash := chr.hash(fmt.Sprintf("%s:%d", node, i))
		chr.ring[hash] = node
	}
}

func (chr *ConsistentHashRing) GetNode(key string) string {
	chr.mu.RLock()
	defer chr.mu.RUnlock()

	if len(chr.ring) == 0 {
		return ""
	}

	hash := chr.hash(key)

	// Find the first node >= hash
	for h, node := range chr.ring {
		if h >= hash {
			return node
		}
	}

	// Wrap around to first node
	for _, node := range chr.ring {
		return node
	}

	return ""
}

func (chr *ConsistentHashRing) hash(key string) uint32 {
	h := crc32.NewIEEE()
	h.Write([]byte(key))
	return h.Sum32()
}

type DistributedRateLimiter struct {
	ring    *ConsistentHashRing
	buckets sync.Map
}

func NewDistributedRateLimiter(nodes []string) *DistributedRateLimiter {
	return &DistributedRateLimiter{
		ring: NewConsistentHashRing(nodes, 3),
	}
}

func (drl *DistributedRateLimiter) Allow(clientID string, limit int64) bool {
	node := drl.ring.GetNode(clientID)
	if node == "" {
		return false
	}

	// Get or create bucket for this client
	bucket, _ := drl.buckets.LoadOrStore(clientID, &atomic.Int64{})
	count := bucket.(*atomic.Int64).Add(1)

	return count <= limit
}

// Tasks 26-30: Simplified implementations
type ServiceMeshProxy struct {
	upstreams map[string]string
	mu        sync.RWMutex
}

func NewServiceMeshProxy() *ServiceMeshProxy {
	return &ServiceMeshProxy{
		upstreams: make(map[string]string),
	}
}

func (smp *ServiceMeshProxy) AddUpstream(service, addr string) {
	smp.mu.Lock()
	defer smp.mu.Unlock()
	smp.upstreams[service] = addr
}

type LoadBalancer struct {
	backends []*Backend
	mu       sync.RWMutex
}

type Backend struct {
	Address string
	Healthy atomic.Bool
}

func NewLoadBalancer(backends []string) *LoadBalancer {
	lb := &LoadBalancer{
		backends: make([]*Backend, len(backends)),
	}

	for i, addr := range backends {
		lb.backends[i] = &Backend{Address: addr}
		lb.backends[i].Healthy.Store(true)
	}

	return lb
}

func (lb *LoadBalancer) HealthCheck() {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	for _, backend := range lb.backends {
		conn, err := net.DialTimeout("tcp", backend.Address, time.Second)
		if err != nil {
			backend.Healthy.Store(false)
		} else {
			backend.Healthy.Store(true)
			conn.Close()
		}
	}
}

type NATTraversal struct {
	stunServer string
	publicIP   net.IP
	publicPort int
}

func NewNATTraversal(stunServer string) *NATTraversal {
	return &NATTraversal{stunServer: stunServer}
}

func (nt *NATTraversal) DiscoverPublicAddress() error {
	// STUN implementation (simplified)
	nt.publicIP = net.ParseIP("1.2.3.4")
	nt.publicPort = 12345
	return nil
}

type P2PNetwork struct {
	peers map[string]net.Conn
	dht   *DHT
	mu    sync.RWMutex
}

type DHT struct {
	buckets map[string][]string
	mu      sync.RWMutex
}

func NewDHT() *DHT {
	return &DHT{
		buckets: make(map[string][]string),
	}
}

func (dht *DHT) Store(key, value string) {
	dht.mu.Lock()
	defer dht.mu.Unlock()

	hash := sha256.Sum256([]byte(key))
	bucket := fmt.Sprintf("%x", hash[:4])

	dht.buckets[bucket] = append(dht.buckets[bucket], value)
}

func (dht *DHT) Find(key string) []string {
	dht.mu.RLock()
	defer dht.mu.RUnlock()

	hash := sha256.Sum256([]byte(key))
	bucket := fmt.Sprintf("%x", hash[:4])

	return dht.buckets[bucket]
}

func NewP2PNetwork() *P2PNetwork {
	return &P2PNetwork{
		peers: make(map[string]net.Conn),
		dht:   NewDHT(),
	}
}

func (p2p *P2PNetwork) Connect(peerID, addr string) error {
	p2p.mu.Lock()
	defer p2p.mu.Unlock()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}

	p2p.peers[peerID] = conn
	return nil
}

// Helper: Message framing
type Frame struct {
	Type uint8
	Data []byte
}

func EncodeFrame(f *Frame) []byte {
	buf := make([]byte, 5+len(f.Data))
	buf[0] = f.Type
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(f.Data)))
	copy(buf[5:], f.Data)
	return buf
}

func DecodeFrame(data []byte) (*Frame, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("frame too short")
	}

	length := binary.BigEndian.Uint32(data[1:5])
	if len(data) < int(5+length) {
		return nil, fmt.Errorf("incomplete frame")
	}

	return &Frame{
		Type: data[0],
		Data: data[5 : 5+length],
	}, nil
}

// Helper: Circuit breaker
type CircuitBreaker struct {
	failures  atomic.Int32
	state     atomic.Int32 // 0=closed, 1=open, 2=half-open
	threshold int32
	timeout   time.Duration
	lastFail  atomic.Int64
}

func NewCircuitBreaker(threshold int32, timeout time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		threshold: threshold,
		timeout:   timeout,
	}
}

func (cb *CircuitBreaker) Call(fn func() error) error {
	if cb.state.Load() == 1 { // Open
		if time.Since(time.Unix(0, cb.lastFail.Load())) > cb.timeout {
			cb.state.Store(2) // Half-open
		} else {
			return fmt.Errorf("circuit breaker open")
		}
	}

	err := fn()
	if err != nil {
		failures := cb.failures.Add(1)
		cb.lastFail.Store(time.Now().UnixNano())

		if failures >= cb.threshold {
			cb.state.Store(1) // Open
		}
		return err
	}

	cb.failures.Store(0)
	cb.state.Store(0) // Closed
	return nil
}

// Helper: Retry with exponential backoff
func RetryWithBackoff(fn func() error, maxRetries int, baseDelay time.Duration) error {
	var err error
	for i := 0; i < maxRetries; i++ {
		err = fn()
		if err == nil {
			return nil
		}

		delay := baseDelay * time.Duration(1<<uint(i))
		time.Sleep(delay + time.Duration(rand.Intn(100))*time.Millisecond)
	}
	return err
}
