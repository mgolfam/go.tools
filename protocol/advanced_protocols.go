package protocol

import (
	"container/heap"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Task 16: Implement a hierarchical token bucket (HTB) scheduler
// Task 17: Build a distributed aggregation protocol (like MapReduce but via streaming)
// Task 18: Write a Go-based packet shaping algorithm for latency-sensitive flows
// Task 19: Implement a protocol fuzzing framework for robustness testing
// Task 20: Build a multipath transport protocol (similar to MPTCP)

// HTBScheduler implements Hierarchical Token Bucket scheduling
type HTBScheduler struct {
	root    *HTBClass
	classes map[uint32]*HTBClass
	mu      sync.RWMutex
}

// HTBClass represents an HTB class
type HTBClass struct {
	ID       uint32
	Parent   *HTBClass
	Children []*HTBClass
	Rate     uint64 // bits per second
	Ceil     uint64 // ceiling rate
	Tokens   int64
	CTokens  int64 // ceiling tokens
	Priority int
	Queue    *PacketQueue
	Stats    *HTBStats
}

// PacketQueue holds packets for a class
type PacketQueue struct {
	packets []*QueuedPacket
	mu      sync.RWMutex
}

// QueuedPacket represents a queued packet
type QueuedPacket struct {
	Data      []byte
	Timestamp time.Time
	Priority  int
}

// HTBStats tracks HTB statistics
type HTBStats struct {
	PacketsSent   uint64
	BytesSent     uint64
	PacketsDropped uint64
	TokensConsumed uint64
}

// NewHTBScheduler creates a new HTB scheduler
func NewHTBScheduler(rootRate, rootCeil uint64) *HTBScheduler {
	root := &HTBClass{
		ID:       1,
		Rate:     rootRate,
		Ceil:     rootCeil,
		Queue:    &PacketQueue{packets: make([]*QueuedPacket, 0)},
		Children: make([]*HTBClass, 0),
		Stats:    &HTBStats{},
	}

	return &HTBScheduler{
		root:    root,
		classes: map[uint32]*HTBClass{1: root},
	}
}

// AddClass adds a class to the HTB hierarchy
func (htb *HTBScheduler) AddClass(id uint32, parentID uint32, rate, ceil uint64, priority int) error {
	htb.mu.Lock()
	defer htb.mu.Unlock()

	parent, exists := htb.classes[parentID]
	if !exists {
		return fmt.Errorf("parent class %d not found", parentID)
	}

	class := &HTBClass{
		ID:       id,
		Parent:   parent,
		Rate:     rate,
		Ceil:     ceil,
		Priority: priority,
		Queue:    &PacketQueue{packets: make([]*QueuedPacket, 0)},
		Children: make([]*HTBClass, 0),
		Stats:    &HTBStats{},
	}

	parent.Children = append(parent.Children, class)
	htb.classes[id] = class

	return nil
}

// Enqueue enqueues a packet to a class
func (htb *HTBScheduler) Enqueue(classID uint32, data []byte, priority int) error {
	htb.mu.RLock()
	class, exists := htb.classes[classID]
	htb.mu.RUnlock()

	if !exists {
		return fmt.Errorf("class %d not found", classID)
	}

	packet := &QueuedPacket{
		Data:      data,
		Timestamp: time.Now(),
		Priority:  priority,
	}

	class.Queue.mu.Lock()
	class.Queue.packets = append(class.Queue.packets, packet)
	class.Queue.mu.Unlock()

	return nil
}

// Schedule schedules packets for transmission
func (htb *HTBScheduler) Schedule() (*QueuedPacket, error) {
	htb.mu.RLock()
	defer htb.mu.RUnlock()

	// Refill tokens
	htb.refillTokens(htb.root, time.Now())

	// Find class with highest priority and available tokens
	class := htb.findSchedulableClass(htb.root)
	if class == nil {
		return nil, fmt.Errorf("no schedulable class")
	}

	// Dequeue packet
	class.Queue.mu.Lock()
	defer class.Queue.mu.Unlock()

	if len(class.Queue.packets) == 0 {
		return nil, fmt.Errorf("no packets in queue")
	}

	packet := class.Queue.packets[0]
	class.Queue.packets = class.Queue.packets[1:]

	// Consume tokens
	tokensNeeded := int64(len(packet.Data) * 8)
	atomic.AddInt64(&class.Tokens, -tokensNeeded)
	atomic.AddUint64(&class.Stats.PacketsSent, 1)
	atomic.AddUint64(&class.Stats.BytesSent, uint64(len(packet.Data)))

	return packet, nil
}

func (htb *HTBScheduler) refillTokens(class *HTBClass, now time.Time) {
	// Simplified token refill
	tokensToAdd := int64(class.Rate / 8) // Convert to bytes per second
	currentTokens := atomic.LoadInt64(&class.Tokens)
	maxTokens := int64(class.Ceil / 8)

	newTokens := currentTokens + tokensToAdd
	if newTokens > maxTokens {
		newTokens = maxTokens
	}

	atomic.StoreInt64(&class.Tokens, newTokens)

	for _, child := range class.Children {
		htb.refillTokens(child, now)
	}
}

func (htb *HTBScheduler) findSchedulableClass(class *HTBClass) *HTBClass {
	if atomic.LoadInt64(&class.Tokens) > 0 && len(class.Queue.packets) > 0 {
		return class
	}

	for _, child := range class.Children {
		if schedulable := htb.findSchedulableClass(child); schedulable != nil {
			return schedulable
		}
	}

	return nil
}

// StreamingAggregator implements distributed streaming aggregation
type StreamingAggregator struct {
	mappers   map[string]*Mapper
	reducers  map[string]*Reducer
	shuffler  *Shuffler
	mu        sync.RWMutex
}

// Mapper performs map operations
type Mapper struct {
	ID       string
	MapFunc  func(interface{}) []KeyValue
	Output   chan KeyValue
}

// Reducer performs reduce operations
type Reducer struct {
	ID         string
	ReduceFunc func(string, []interface{}) interface{}
	Input      chan KeyValue
	Output     chan KeyValue
}

// KeyValue represents a key-value pair
type KeyValue struct {
	Key   string
	Value interface{}
}

// Shuffler shuffles data between mappers and reducers
type Shuffler struct {
	partitions map[string]chan KeyValue
	mu         sync.RWMutex
}

// NewStreamingAggregator creates a new streaming aggregator
func NewStreamingAggregator() *StreamingAggregator {
	return &StreamingAggregator{
		mappers:  make(map[string]*Mapper),
		reducers: make(map[string]*Reducer),
		shuffler: &Shuffler{partitions: make(map[string]chan KeyValue)},
	}
}

// AddMapper adds a mapper
func (sa *StreamingAggregator) AddMapper(id string, mapFunc func(interface{}) []KeyValue) {
	sa.mu.Lock()
	defer sa.mu.Unlock()

	sa.mappers[id] = &Mapper{
		ID:      id,
		MapFunc: mapFunc,
		Output:  make(chan KeyValue, 1000),
	}
}

// AddReducer adds a reducer
func (sa *StreamingAggregator) AddReducer(id string, reduceFunc func(string, []interface{}) interface{}) {
	sa.mu.Lock()
	defer sa.mu.Unlock()

	sa.reducers[id] = &Reducer{
		ID:         id,
		ReduceFunc: reduceFunc,
		Input:      make(chan KeyValue, 1000),
		Output:     make(chan KeyValue, 1000),
	}
}

// Map processes input through mappers
func (sa *StreamingAggregator) Map(mapperID string, input interface{}) error {
	sa.mu.RLock()
	mapper, exists := sa.mappers[mapperID]
	sa.mu.RUnlock()

	if !exists {
		return fmt.Errorf("mapper %s not found", mapperID)
	}

	results := mapper.MapFunc(input)
	for _, kv := range results {
		mapper.Output <- kv
	}

	return nil
}

// PacketShaper shapes packets for latency-sensitive flows
type PacketShaper struct {
	flows map[string]*Flow
	mu    sync.RWMutex
}

// Flow represents a network flow
type Flow struct {
	ID            string
	Priority      int
	MaxLatency    time.Duration
	RateLimitBps  uint64
	CurrentRate   uint64
	PacketQueue   *PriorityQueue
	LastSentTime  time.Time
}

// PriorityQueue implements a priority queue
type PriorityQueue []*PriorityPacket

// PriorityPacket represents a packet with priority
type PriorityPacket struct {
	Data      []byte
	Priority  int
	Deadline  time.Time
	Index     int
}

func (pq PriorityQueue) Len() int { return len(pq) }

func (pq PriorityQueue) Less(i, j int) bool {
	return pq[i].Priority > pq[j].Priority
}

func (pq PriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].Index = i
	pq[j].Index = j
}

func (pq *PriorityQueue) Push(x interface{}) {
	n := len(*pq)
	item := x.(*PriorityPacket)
	item.Index = n
	*pq = append(*pq, item)
}

func (pq *PriorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.Index = -1
	*pq = old[0 : n-1]
	return item
}

// NewPacketShaper creates a new packet shaper
func NewPacketShaper() *PacketShaper {
	return &PacketShaper{
		flows: make(map[string]*Flow),
	}
}

// AddFlow adds a flow
func (ps *PacketShaper) AddFlow(id string, priority int, maxLatency time.Duration, rateLimitBps uint64) {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	pq := make(PriorityQueue, 0)
	heap.Init(&pq)

	ps.flows[id] = &Flow{
		ID:           id,
		Priority:     priority,
		MaxLatency:   maxLatency,
		RateLimitBps: rateLimitBps,
		PacketQueue:  &pq,
	}
}

// ShapePacket shapes a packet
func (ps *PacketShaper) ShapePacket(flowID string, data []byte, deadline time.Time) error {
	ps.mu.RLock()
	flow, exists := ps.flows[flowID]
	ps.mu.RUnlock()

	if !exists {
		return fmt.Errorf("flow %s not found", flowID)
	}

	packet := &PriorityPacket{
		Data:     data,
		Priority: flow.Priority,
		Deadline: deadline,
	}

	heap.Push(flow.PacketQueue, packet)

	return nil
}

// Dequeue dequeues next packet to send
func (ps *PacketShaper) Dequeue() (*PriorityPacket, error) {
	ps.mu.RLock()
	defer ps.mu.RUnlock()

	var nextPacket *PriorityPacket
	var selectedFlow *Flow

	for _, flow := range ps.flows {
		if flow.PacketQueue.Len() > 0 {
			packet := (*flow.PacketQueue)[0]
			if nextPacket == nil || packet.Priority > nextPacket.Priority {
				nextPacket = packet
				selectedFlow = flow
			}
		}
	}

	if nextPacket == nil {
		return nil, fmt.Errorf("no packets to dequeue")
	}

	heap.Pop(selectedFlow.PacketQueue)

	return nextPacket, nil
}

// ProtocolFuzzer implements protocol fuzzing framework
type ProtocolFuzzer struct {
	generators map[string]FuzzGenerator
	mutations  []MutationFunc
	testCases  []*FuzzTestCase
	mu         sync.RWMutex
}

// FuzzGenerator generates test inputs
type FuzzGenerator interface {
	Generate() []byte
}

// MutationFunc mutates input
type MutationFunc func([]byte) []byte

// FuzzTestCase represents a fuzz test case
type FuzzTestCase struct {
	Input     []byte
	Mutations [][]byte
	Crashes   int
	Coverage  float64
}

// NewProtocolFuzzer creates a new protocol fuzzer
func NewProtocolFuzzer() *ProtocolFuzzer {
	return &ProtocolFuzzer{
		generators: make(map[string]FuzzGenerator),
		mutations:  make([]MutationFunc, 0),
		testCases:  make([]*FuzzTestCase, 0),
	}
}

// AddMutation adds a mutation function
func (pf *ProtocolFuzzer) AddMutation(mutation MutationFunc) {
	pf.mu.Lock()
	defer pf.mu.Unlock()

	pf.mutations = append(pf.mutations, mutation)
}

// Fuzz performs fuzzing
func (pf *ProtocolFuzzer) Fuzz(input []byte, iterations int) []*FuzzTestCase {
	pf.mu.Lock()
	defer pf.mu.Unlock()

	testCase := &FuzzTestCase{
		Input:     input,
		Mutations: make([][]byte, 0),
	}

	for i := 0; i < iterations; i++ {
		mutated := input
		for _, mutation := range pf.mutations {
			mutated = mutation(mutated)
		}
		testCase.Mutations = append(testCase.Mutations, mutated)
	}

	pf.testCases = append(pf.testCases, testCase)

	return pf.testCases
}

// MultipathTransport implements multipath transport (MPTCP-like)
type MultipathTransport struct {
	subflows map[string]*Subflow
	scheduler *SubflowScheduler
	mu       sync.RWMutex
}

// Subflow represents a transport subflow
type Subflow struct {
	ID        string
	LocalAddr string
	RemoteAddr string
	RTT       time.Duration
	CongestionWindow uint32
	BytesSent uint64
	Active    bool
}

// SubflowScheduler schedules data across subflows
type SubflowScheduler struct {
	policy SchedulingPolicy
}

// SchedulingPolicy defines scheduling policy
type SchedulingPolicy int

const (
	PolicyRoundRobin SchedulingPolicy = iota
	PolicyLowestRTT
	PolicyLoadBalance
)

// NewMultipathTransport creates a new multipath transport
func NewMultipathTransport(policy SchedulingPolicy) *MultipathTransport {
	return &MultipathTransport{
		subflows: make(map[string]*Subflow),
		scheduler: &SubflowScheduler{policy: policy},
	}
}

// AddSubflow adds a subflow
func (mpt *MultipathTransport) AddSubflow(id, localAddr, remoteAddr string) error {
	mpt.mu.Lock()
	defer mpt.mu.Unlock()

	if _, exists := mpt.subflows[id]; exists {
		return fmt.Errorf("subflow %s already exists", id)
	}

	mpt.subflows[id] = &Subflow{
		ID:         id,
		LocalAddr:  localAddr,
		RemoteAddr: remoteAddr,
		Active:     true,
	}

	return nil
}

// SelectSubflow selects a subflow for sending
func (mpt *MultipathTransport) SelectSubflow() (*Subflow, error) {
	mpt.mu.RLock()
	defer mpt.mu.RUnlock()

	var selected *Subflow

	switch mpt.scheduler.policy {
	case PolicyLowestRTT:
		var lowestRTT time.Duration
		for _, subflow := range mpt.subflows {
			if !subflow.Active {
				continue
			}
			if selected == nil || subflow.RTT < lowestRTT {
				selected = subflow
				lowestRTT = subflow.RTT
			}
		}
	case PolicyRoundRobin:
		for _, subflow := range mpt.subflows {
			if subflow.Active {
				selected = subflow
				break
			}
		}
	}

	if selected == nil {
		return nil, fmt.Errorf("no active subflows")
	}

	return selected, nil
}

// Send sends data over selected subflow
func (mpt *MultipathTransport) Send(data []byte) error {
	subflow, err := mpt.SelectSubflow()
	if err != nil {
		return err
	}

	atomic.AddUint64(&subflow.BytesSent, uint64(len(data)))

	return nil
}
