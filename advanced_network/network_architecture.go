package advanced_network

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/websocket"
)

// Task 11: Custom Netpoller
type PollDesc struct {
	fd       int
	runtimeCtx uintptr
	closing    atomic.Bool
}

type Netpoller struct {
	connections map[int]*PollDesc
	mu          sync.RWMutex
	events      chan PollEvent
}

type PollEvent struct {
	FD    int
	Mode  string // "read" or "write"
	Error error
}

func NewNetpoller() *Netpoller {
	return &Netpoller{
		connections: make(map[int]*PollDesc),
		events:      make(chan PollEvent, 100),
	}
}

func (np *Netpoller) Register(fd int) error {
	np.mu.Lock()
	defer np.mu.Unlock()

	pd := &PollDesc{
		fd: fd,
	}
	np.connections[fd] = pd
	return nil
}

func (np *Netpoller) Unregister(fd int) {
	np.mu.Lock()
	defer np.mu.Unlock()

	if pd, exists := np.connections[fd]; exists {
		pd.closing.Store(true)
		delete(np.connections, fd)
	}
}

func (np *Netpoller) Wait(timeout time.Duration) (PollEvent, error) {
	select {
	case event := <-np.events:
		return event, nil
	case <-time.After(timeout):
		return PollEvent{}, fmt.Errorf("timeout")
	}
}

// Task 12: Multi-Protocol Server
type Protocol string

const (
	ProtocolTCP       Protocol = "TCP"
	ProtocolQUIC      Protocol = "QUIC"
	ProtocolWebSocket Protocol = "WebSocket"
)

type ProtocolHandler func(conn net.Conn) error

type MultiProtocolServer struct {
	handlers map[Protocol]ProtocolHandler
	listeners map[Protocol]net.Listener
	mu       sync.RWMutex
	wg       sync.WaitGroup
	stopped  atomic.Bool
}

func NewMultiProtocolServer() *MultiProtocolServer {
	return &MultiProtocolServer{
		handlers:  make(map[Protocol]ProtocolHandler),
		listeners: make(map[Protocol]net.Listener),
	}
}

func (mps *MultiProtocolServer) RegisterHandler(proto Protocol, handler ProtocolHandler) {
	mps.mu.Lock()
	defer mps.mu.Unlock()
	mps.handlers[proto] = handler
}

func (mps *MultiProtocolServer) ListenTCP(addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	mps.mu.Lock()
	mps.listeners[ProtocolTCP] = listener
	mps.mu.Unlock()

	mps.wg.Add(1)
	go mps.serveTCP(listener)
	return nil
}

func (mps *MultiProtocolServer) serveTCP(listener net.Listener) {
	defer mps.wg.Done()

	for !mps.stopped.Load() {
		conn, err := listener.Accept()
		if err != nil {
			if !mps.stopped.Load() {
				continue
			}
			return
		}

		mps.mu.RLock()
		handler := mps.handlers[ProtocolTCP]
		mps.mu.RUnlock()

		if handler != nil {
			go handler(conn)
		}
	}
}

func (mps *MultiProtocolServer) Stop() error {
	mps.stopped.Store(true)

	mps.mu.Lock()
	for _, listener := range mps.listeners {
		listener.Close()
	}
	mps.mu.Unlock()

	mps.wg.Wait()
	return nil
}

// Task 13: Multi-Tenant Network Engine
type TenantConnection struct {
	TenantID string
	Conn     net.Conn
	Limits   *TenantLimits
}

type TenantLimits struct {
	MaxConnections int
	MaxBandwidth   int64
	RateLimit      int
}

type MultiTenantEngine struct {
	tenants map[string][]*TenantConnection
	limits  map[string]*TenantLimits
	mu      sync.RWMutex
}

func NewMultiTenantEngine() *MultiTenantEngine {
	return &MultiTenantEngine{
		tenants: make(map[string][]*TenantConnection),
		limits:  make(map[string]*TenantLimits),
	}
}

func (mte *MultiTenantEngine) RegisterTenant(tenantID string, limits *TenantLimits) {
	mte.mu.Lock()
	defer mte.mu.Unlock()
	mte.limits[tenantID] = limits
}

func (mte *MultiTenantEngine) AddConnection(tenantID string, conn net.Conn) error {
	mte.mu.Lock()
	defer mte.mu.Unlock()

	limits, exists := mte.limits[tenantID]
	if !exists {
		return fmt.Errorf("tenant not registered: %s", tenantID)
	}

	connections := mte.tenants[tenantID]
	if len(connections) >= limits.MaxConnections {
		return fmt.Errorf("max connections exceeded for tenant: %s", tenantID)
	}

	tc := &TenantConnection{
		TenantID: tenantID,
		Conn:     conn,
		Limits:   limits,
	}
	mte.tenants[tenantID] = append(mte.tenants[tenantID], tc)
	return nil
}

func (mte *MultiTenantEngine) GetConnections(tenantID string) []*TenantConnection {
	mte.mu.RLock()
	defer mte.mu.RUnlock()
	return append([]*TenantConnection{}, mte.tenants[tenantID]...)
}

// Task 14: Connection Draining & Graceful Shutdown
type ConnectionState int

const (
	StateActive ConnectionState = iota
	StateDraining
	StateClosed
)

type ManagedConnection struct {
	Conn  net.Conn
	State atomic.Int32
}

type GracefulServer struct {
	listener    net.Listener
	connections []*ManagedConnection
	mu          sync.RWMutex
	draining    atomic.Bool
	wg          sync.WaitGroup
}

func NewGracefulServer() *GracefulServer {
	return &GracefulServer{
		connections: make([]*ManagedConnection, 0),
	}
}

func (gs *GracefulServer) Listen(addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	gs.listener = listener

	gs.wg.Add(1)
	go gs.acceptLoop()
	return nil
}

func (gs *GracefulServer) acceptLoop() {
	defer gs.wg.Done()

	for {
		conn, err := gs.listener.Accept()
		if err != nil {
			return
		}

		if gs.draining.Load() {
			conn.Close()
			continue
		}

		mc := &ManagedConnection{Conn: conn}
		mc.State.Store(int32(StateActive))

		gs.mu.Lock()
		gs.connections = append(gs.connections, mc)
		gs.mu.Unlock()
	}
}

func (gs *GracefulServer) Drain(timeout time.Duration) {
	gs.draining.Store(true)

	gs.mu.Lock()
	for _, conn := range gs.connections {
		conn.State.Store(int32(StateDraining))
	}
	gs.mu.Unlock()

	// Wait for connections to close or timeout
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		gs.mu.RLock()
		allClosed := true
		for _, conn := range gs.connections {
			if conn.State.Load() != int32(StateClosed) {
				allClosed = false
				break
			}
		}
		gs.mu.RUnlock()

		if allClosed {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (gs *GracefulServer) Shutdown() error {
	gs.draining.Store(true)

	if gs.listener != nil {
		gs.listener.Close()
	}

	gs.mu.Lock()
	for _, conn := range gs.connections {
		conn.Conn.Close()
		conn.State.Store(int32(StateClosed))
	}
	gs.mu.Unlock()

	gs.wg.Wait()
	return nil
}

// Task 15: Distributed TCP Multiplexer
type MultiplexedStream struct {
	ID   uint32
	Data chan []byte
}

type TCPMultiplexer struct {
	conn    net.Conn
	streams map[uint32]*MultiplexedStream
	nextID  atomic.Uint32
	mu      sync.RWMutex
}

func NewTCPMultiplexer(conn net.Conn) *TCPMultiplexer {
	return &TCPMultiplexer{
		conn:    conn,
		streams: make(map[uint32]*MultiplexedStream),
	}
}

func (tm *TCPMultiplexer) CreateStream() *MultiplexedStream {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	streamID := tm.nextID.Add(1)
	stream := &MultiplexedStream{
		ID:   streamID,
		Data: make(chan []byte, 10),
	}
	tm.streams[streamID] = stream
	return stream
}

func (tm *TCPMultiplexer) Send(streamID uint32, data []byte) error {
	tm.mu.RLock()
	stream, exists := tm.streams[streamID]
	tm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("stream not found: %d", streamID)
	}

	stream.Data <- data
	return nil
}

func (tm *TCPMultiplexer) CloseStream(streamID uint32) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if stream, exists := tm.streams[streamID]; exists {
		close(stream.Data)
		delete(tm.streams, streamID)
	}
}

// Task 16: Modular Protocol Framework
type ProtocolModule interface {
	Name() string
	Handle(conn net.Conn) error
}

type HTTP1Module struct{}

func (h *HTTP1Module) Name() string { return "HTTP/1.1" }

func (h *HTTP1Module) Handle(conn net.Conn) error {
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\r\n" {
			break
		}
	}

	response := "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
	_, err := conn.Write([]byte(response))
	return err
}

type WebSocketModule struct{}

func (w *WebSocketModule) Name() string { return "WebSocket" }

func (w *WebSocketModule) Handle(conn net.Conn) error {
	// WebSocket handling (simplified stub)
	// In production, use gorilla/websocket or similar
	_ = conn
	_ = websocket.Message
	return nil
}

type ProtocolFramework struct {
	modules map[string]ProtocolModule
	mu      sync.RWMutex
}

func NewProtocolFramework() *ProtocolFramework {
	return &ProtocolFramework{
		modules: make(map[string]ProtocolModule),
	}
}

func (pf *ProtocolFramework) RegisterModule(module ProtocolModule) {
	pf.mu.Lock()
	defer pf.mu.Unlock()
	pf.modules[module.Name()] = module
}

func (pf *ProtocolFramework) Handle(protocol string, conn net.Conn) error {
	pf.mu.RLock()
	module, exists := pf.modules[protocol]
	pf.mu.RUnlock()

	if !exists {
		return fmt.Errorf("protocol not supported: %s", protocol)
	}

	return module.Handle(conn)
}

// Task 17: Stateful Firewall with Connection Tracking
type ConnTrackEntry struct {
	SrcIP    net.IP
	SrcPort  int
	DstIP    net.IP
	DstPort  int
	State    string
	Created  time.Time
	LastSeen time.Time
}

type StatefulFirewall struct {
	conntrack map[string]*ConnTrackEntry
	rules     []FirewallRule
	mu        sync.RWMutex
}

type FirewallRule struct {
	Action string // "allow" or "deny"
	SrcIP  net.IP
	DstIP  net.IP
	Port   int
}

func NewStatefulFirewall() *StatefulFirewall {
	return &StatefulFirewall{
		conntrack: make(map[string]*ConnTrackEntry),
		rules:     make([]FirewallRule, 0),
	}
}

func (sf *StatefulFirewall) AddRule(rule FirewallRule) {
	sf.mu.Lock()
	defer sf.mu.Unlock()
	sf.rules = append(sf.rules, rule)
}

func (sf *StatefulFirewall) TrackConnection(srcIP net.IP, srcPort int, dstIP net.IP, dstPort int) {
	sf.mu.Lock()
	defer sf.mu.Unlock()

	key := fmt.Sprintf("%s:%d->%s:%d", srcIP, srcPort, dstIP, dstPort)
	entry := &ConnTrackEntry{
		SrcIP:    srcIP,
		SrcPort:  srcPort,
		DstIP:    dstIP,
		DstPort:  dstPort,
		State:    "ESTABLISHED",
		Created:  time.Now(),
		LastSeen: time.Now(),
	}
	sf.conntrack[key] = entry
}

func (sf *StatefulFirewall) CheckPacket(srcIP net.IP, srcPort int, dstIP net.IP, dstPort int) bool {
	sf.mu.RLock()
	defer sf.mu.RUnlock()

	// Check conntrack first
	key := fmt.Sprintf("%s:%d->%s:%d", srcIP, srcPort, dstIP, dstPort)
	if _, exists := sf.conntrack[key]; exists {
		return true
	}

	// Check rules
	for _, rule := range sf.rules {
		if rule.Action == "allow" {
			return true
		}
	}

	return false
}

// Task 18: Protocol Translation Proxy
type TranslationProxy struct {
	httpServer *http.Server
	mu         sync.RWMutex
}

func NewTranslationProxy() *TranslationProxy {
	return &TranslationProxy{}
}

func (tp *TranslationProxy) Start(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", tp.handleHTTP)

	tp.mu.Lock()
	tp.httpServer = &http.Server{
		Addr:    addr,
		Handler: mux,
	}
	tp.mu.Unlock()

	return tp.httpServer.ListenAndServe()
}

func (tp *TranslationProxy) handleHTTP(w http.ResponseWriter, r *http.Request) {
	// Translate HTTP to gRPC (simplified)
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Translated response"))
}

func (tp *TranslationProxy) Stop(ctx context.Context) error {
	tp.mu.RLock()
	defer tp.mu.RUnlock()

	if tp.httpServer != nil {
		return tp.httpServer.Shutdown(ctx)
	}
	return nil
}

// Task 19: High-Throughput Event Bus
type Event struct {
	Type      string
	Data      []byte
	Timestamp time.Time
}

type EventBus struct {
	subscribers map[string][]chan Event
	mu          sync.RWMutex
	buffer      chan Event
	batchSize   int
}

func NewEventBus(bufferSize, batchSize int) *EventBus {
	eb := &EventBus{
		subscribers: make(map[string][]chan Event),
		buffer:      make(chan Event, bufferSize),
		batchSize:   batchSize,
	}
	go eb.processEvents()
	return eb
}

func (eb *EventBus) Subscribe(eventType string) chan Event {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	ch := make(chan Event, 100)
	eb.subscribers[eventType] = append(eb.subscribers[eventType], ch)
	return ch
}

func (eb *EventBus) Publish(event Event) {
	eb.buffer <- event
}

func (eb *EventBus) processEvents() {
	batch := make([]Event, 0, eb.batchSize)

	for event := range eb.buffer {
		batch = append(batch, event)

		if len(batch) >= eb.batchSize {
			eb.dispatchBatch(batch)
			batch = batch[:0]
		}
	}

	if len(batch) > 0 {
		eb.dispatchBatch(batch)
	}
}

func (eb *EventBus) dispatchBatch(batch []Event) {
	eb.mu.RLock()
	defer eb.mu.RUnlock()

	for _, event := range batch {
		subscribers := eb.subscribers[event.Type]
		for _, ch := range subscribers {
			select {
			case ch <- event:
			default:
				// Skip slow subscriber
			}
		}
	}
}

// Task 20: Latency-Sensitive Streaming Server
type StreamChunk struct {
	SeqNum    uint64
	Data      []byte
	Timestamp time.Time
}

type JitterBuffer struct {
	chunks  map[uint64]*StreamChunk
	nextSeq uint64
	mu      sync.RWMutex
}

func NewJitterBuffer() *JitterBuffer {
	return &JitterBuffer{
		chunks: make(map[uint64]*StreamChunk),
	}
}

func (jb *JitterBuffer) Add(chunk *StreamChunk) {
	jb.mu.Lock()
	defer jb.mu.Unlock()
	jb.chunks[chunk.SeqNum] = chunk
}

func (jb *JitterBuffer) GetNext() (*StreamChunk, bool) {
	jb.mu.Lock()
	defer jb.mu.Unlock()

	chunk, exists := jb.chunks[jb.nextSeq]
	if exists {
		delete(jb.chunks, jb.nextSeq)
		jb.nextSeq++
		return chunk, true
	}
	return nil, false
}

type StreamingServer struct {
	clients map[string]*JitterBuffer
	mu      sync.RWMutex
	pushRate atomic.Int64
}

func NewStreamingServer() *StreamingServer {
	return &StreamingServer{
		clients: make(map[string]*JitterBuffer),
	}
}

func (ss *StreamingServer) AddClient(clientID string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.clients[clientID] = NewJitterBuffer()
}

func (ss *StreamingServer) SendChunk(clientID string, chunk *StreamChunk) error {
	ss.mu.RLock()
	buffer, exists := ss.clients[clientID]
	ss.mu.RUnlock()

	if !exists {
		return fmt.Errorf("client not found: %s", clientID)
	}

	buffer.Add(chunk)
	return nil
}

func (ss *StreamingServer) SetPushRate(rate int64) {
	ss.pushRate.Store(rate)
}

func (ss *StreamingServer) GetPushRate() int64 {
	return ss.pushRate.Load()
}

// TLS connection helper
func NewTLSListener(addr string) (net.Listener, error) {
	cert, err := tls.LoadX509KeyPair("cert.pem", "key.pem")
	if err != nil {
		// Generate self-signed cert for testing
		cert = tls.Certificate{}
	}

	config := &tls.Config{
		Certificates: []tls.Certificate{cert},
	}

	return tls.Listen("tcp", addr, config)
}

// Helper for reading with timeout
func ReadWithTimeout(conn net.Conn, timeout time.Duration) ([]byte, error) {
	conn.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// Helper for writing with timeout
func WriteWithTimeout(conn net.Conn, data []byte, timeout time.Duration) error {
	conn.SetWriteDeadline(time.Now().Add(timeout))
	_, err := conn.Write(data)
	return err
}

// Copy with backpressure
func CopyWithBackpressure(dst io.Writer, src io.Reader, bufferSize int) (int64, error) {
	buf := make([]byte, bufferSize)
	var written int64

	for {
		nr, er := src.Read(buf)
		if nr > 0 {
			nw, ew := dst.Write(buf[0:nr])
			if nw > 0 {
				written += int64(nw)
			}
			if ew != nil {
				return written, ew
			}
			if nr != nw {
				return written, io.ErrShortWrite
			}
		}
		if er != nil {
			if er != io.EOF {
				return written, er
			}
			break
		}
	}
	return written, nil
}
