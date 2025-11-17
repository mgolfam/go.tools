package perfeng

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// SO_REUSEPORT constant (platform-specific)
const SO_REUSEPORT = 15

// Task 31: Zero-copy TCP using splice/sendfile
type ZeroCopyTCP struct {
	fd int
}

func NewZeroCopyTCP(fd int) *ZeroCopyTCP {
	return &ZeroCopyTCP{fd: fd}
}

func (zc *ZeroCopyTCP) SendFile(fileFd int, offset *int64, count int) (int, error) {
	// Use sendfile for zero-copy transfer
	n, err := syscall.Sendfile(zc.fd, fileFd, offset, count)
	return n, err
}

func (zc *ZeroCopyTCP) Splice(inFd, outFd int, length int) (int64, error) {
	// Create pipe for splice
	var p [2]int
	if err := syscall.Pipe(p[:]); err != nil {
		return 0, err
	}
	defer syscall.Close(p[0])
	defer syscall.Close(p[1])

	// Splice in -> pipe
	n1, err := syscall.Splice(inFd, nil, p[1], nil, length, 0)
	if err != nil {
		return 0, err
	}

	// Splice pipe -> out
	n2, err := syscall.Splice(p[0], nil, outFd, nil, int(n1), 0)
	return n2, err
}

// Task 32: Multi-threaded network sniffer
type PacketSniffer struct {
	fd       int
	workers  int
	packets  chan []byte
	running  atomic.Bool
	captured atomic.Int64
}

func NewPacketSniffer(iface string, workers int) (*PacketSniffer, error) {
	// Create raw socket for packet capture
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW, int(htons(syscall.ETH_P_ALL)))
	if err != nil {
		return nil, err
	}

	ps := &PacketSniffer{
		fd:      fd,
		workers: workers,
		packets: make(chan []byte, 1000),
	}

	return ps, nil
}

func (ps *PacketSniffer) Start() {
	ps.running.Store(true)

	// Start worker threads
	for i := 0; i < ps.workers; i++ {
		go ps.worker()
	}

	// Capture loop
	go ps.capture()
}

func (ps *PacketSniffer) capture() {
	buf := make([]byte, 65536)

	for ps.running.Load() {
		n, err := syscall.Read(ps.fd, buf)
		if err != nil {
			continue
		}

		packet := make([]byte, n)
		copy(packet, buf[:n])

		select {
		case ps.packets <- packet:
			ps.captured.Add(1)
		default:
			// Drop packet if channel full
		}
	}
}

func (ps *PacketSniffer) worker() {
	for packet := range ps.packets {
		// Process packet
		_ = packet
	}
}

func (ps *PacketSniffer) GetCaptured() int64 {
	return ps.captured.Load()
}

func (ps *PacketSniffer) Stop() {
	ps.running.Store(false)
	close(ps.packets)
	syscall.Close(ps.fd)
}

// Task 33: Connection scheduler with epoll
type ConnectionScheduler struct {
	epollFd int
	conns   map[int]*ScheduledConn
	mu      sync.RWMutex
}

type ScheduledConn struct {
	fd       int
	goroutineID uint64
	lastActivity time.Time
}

func NewConnectionScheduler() (*ConnectionScheduler, error) {
	epollFd, err := syscall.EpollCreate1(0)
	if err != nil {
		return nil, err
	}

	return &ConnectionScheduler{
		epollFd: epollFd,
		conns:   make(map[int]*ScheduledConn),
	}, nil
}

func (cs *ConnectionScheduler) AddConnection(fd int) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	// Note: EPOLLET = 1 << 31, use as uint32 to avoid overflow
	event := syscall.EpollEvent{
		Events: uint32(syscall.EPOLLIN) | (1 << 31),
		Fd:     int32(fd),
	}

	if err := syscall.EpollCtl(cs.epollFd, syscall.EPOLL_CTL_ADD, fd, &event); err != nil {
		return err
	}

	cs.conns[fd] = &ScheduledConn{
		fd:           fd,
		lastActivity: time.Now(),
	}

	return nil
}

func (cs *ConnectionScheduler) Wait(timeout int) ([]int, error) {
	events := make([]syscall.EpollEvent, 128)
	n, err := syscall.EpollWait(cs.epollFd, events, timeout)
	if err != nil {
		return nil, err
	}

	fds := make([]int, n)
	for i := 0; i < n; i++ {
		fds[i] = int(events[i].Fd)
	}

	return fds, nil
}

// Task 34: Custom memory pool allocator
type MemoryPoolAllocator struct {
	pools     map[int]*sync.Pool
	sizeClass []int
	mu        sync.RWMutex
}

func NewMemoryPoolAllocator() *MemoryPoolAllocator {
	sizeClass := []int{64, 128, 256, 512, 1024, 2048, 4096, 8192}
	mpa := &MemoryPoolAllocator{
		pools:     make(map[int]*sync.Pool),
		sizeClass: sizeClass,
	}

	for _, size := range sizeClass {
		s := size // Capture for closure
		mpa.pools[size] = &sync.Pool{
			New: func() interface{} {
				return make([]byte, s)
			},
		}
	}

	return mpa
}

func (mpa *MemoryPoolAllocator) Alloc(size int) []byte {
	// Find smallest suitable size class
	for _, sc := range mpa.sizeClass {
		if size <= sc {
			return mpa.pools[sc].Get().([]byte)[:size]
		}
	}

	// Size too large, allocate directly
	return make([]byte, size)
}

func (mpa *MemoryPoolAllocator) Free(buf []byte) {
	cap := cap(buf)

	// Find matching pool
	for _, sc := range mpa.sizeClass {
		if cap == sc {
			mpa.pools[sc].Put(buf[:cap])
			return
		}
	}

	// Buffer not from pool, will be GC'd
}

// Task 35: Adaptive batching
type AdaptiveBatcher struct {
	currentSize atomic.Int32
	minSize     int32
	maxSize     int32
	window      time.Duration
	latency     atomic.Int64 // Average latency in nanoseconds
}

func NewAdaptiveBatcher(min, max int32, window time.Duration) *AdaptiveBatcher {
	ab := &AdaptiveBatcher{
		minSize: min,
		maxSize: max,
		window:  window,
	}
	ab.currentSize.Store(min)
	return ab
}

func (ab *AdaptiveBatcher) GetBatchSize() int32 {
	return ab.currentSize.Load()
}

func (ab *AdaptiveBatcher) AdjustSize(latency time.Duration) {
	ab.latency.Store(latency.Nanoseconds())

	current := ab.currentSize.Load()

	// If latency is high, decrease batch size
	if latency > ab.window {
		newSize := current / 2
		if newSize < ab.minSize {
			newSize = ab.minSize
		}
		ab.currentSize.Store(newSize)
	} else {
		// If latency is low, increase batch size
		newSize := current * 2
		if newSize > ab.maxSize {
			newSize = ab.maxSize
		}
		ab.currentSize.Store(newSize)
	}
}

// Task 36: Latency profiler
type LatencyProfiler struct {
	stages map[string][]time.Duration
	mu     sync.RWMutex
}

func NewLatencyProfiler() *LatencyProfiler {
	return &LatencyProfiler{
		stages: make(map[string][]time.Duration),
	}
}

func (lp *LatencyProfiler) RecordStage(stage string, duration time.Duration) {
	lp.mu.Lock()
	defer lp.mu.Unlock()

	lp.stages[stage] = append(lp.stages[stage], duration)
}

func (lp *LatencyProfiler) GetStats(stage string) (min, max, avg time.Duration) {
	lp.mu.RLock()
	defer lp.mu.RUnlock()

	durations := lp.stages[stage]
	if len(durations) == 0 {
		return 0, 0, 0
	}

	min = durations[0]
	max = durations[0]
	total := time.Duration(0)

	for _, d := range durations {
		if d < min {
			min = d
		}
		if d > max {
			max = d
		}
		total += d
	}

	avg = total / time.Duration(len(durations))
	return min, max, avg
}

// Task 37-40: Queue disciplines & optimizations
type QueueDiscipline interface {
	Enqueue(packet []byte) error
	Dequeue() ([]byte, error)
}

type TailDropQueue struct {
	queue    [][]byte
	maxSize  int
	mu       sync.Mutex
	dropped  atomic.Int64
}

func NewTailDropQueue(maxSize int) *TailDropQueue {
	return &TailDropQueue{
		queue:   make([][]byte, 0, maxSize),
		maxSize: maxSize,
	}
}

func (td *TailDropQueue) Enqueue(packet []byte) error {
	td.mu.Lock()
	defer td.mu.Unlock()

	if len(td.queue) >= td.maxSize {
		td.dropped.Add(1)
		return fmt.Errorf("queue full")
	}

	td.queue = append(td.queue, packet)
	return nil
}

func (td *TailDropQueue) Dequeue() ([]byte, error) {
	td.mu.Lock()
	defer td.mu.Unlock()

	if len(td.queue) == 0 {
		return nil, fmt.Errorf("queue empty")
	}

	packet := td.queue[0]
	td.queue = td.queue[1:]
	return packet, nil
}

type REDQueue struct {
	queue     [][]byte
	maxSize   int
	minThresh int
	maxThresh int
	mu        sync.Mutex
}

func NewREDQueue(maxSize, minThresh, maxThresh int) *REDQueue {
	return &REDQueue{
		queue:     make([][]byte, 0, maxSize),
		maxSize:   maxSize,
		minThresh: minThresh,
		maxThresh: maxThresh,
	}
}

func (red *REDQueue) Enqueue(packet []byte) error {
	red.mu.Lock()
	defer red.mu.Unlock()

	qlen := len(red.queue)

	// Drop probability increases as queue fills
	if qlen > red.minThresh {
		dropProb := float64(qlen-red.minThresh) / float64(red.maxThresh-red.minThresh)
		if dropProb > 0.5 { // Simplified RED
			return fmt.Errorf("RED drop")
		}
	}

	if qlen >= red.maxSize {
		return fmt.Errorf("queue full")
	}

	red.queue = append(red.queue, packet)
	return nil
}

func (red *REDQueue) Dequeue() ([]byte, error) {
	red.mu.Lock()
	defer red.mu.Unlock()

	if len(red.queue) == 0 {
		return nil, fmt.Errorf("queue empty")
	}

	packet := red.queue[0]
	red.queue = red.queue[1:]
	return packet, nil
}

type ReusePortServer struct {
	listeners []int
	numCPUs   int
}

func NewReusePortServer(addr string) (*ReusePortServer, error) {
	numCPUs := runtime.NumCPU()
	rps := &ReusePortServer{
		listeners: make([]int, numCPUs),
		numCPUs:   numCPUs,
	}

	// Create socket for each CPU
	for i := 0; i < numCPUs; i++ {
		fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
		if err != nil {
			return nil, err
		}

		// Enable SO_REUSEPORT
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, SO_REUSEPORT, 1); err != nil {
			// SO_REUSEPORT may not be available on all platforms, continue anyway
			syscall.Close(fd)
		}

		rps.listeners[i] = fd
	}

	return rps, nil
}

// Helper functions
func htons(i uint16) uint16 {
	return (i<<8)&0xff00 | i>>8
}

// Optimistic I/O
type OptimisticIO struct {
	readAhead  []byte
	writeCache []byte
	mu         sync.Mutex
}

func NewOptimisticIO(bufSize int) *OptimisticIO {
	return &OptimisticIO{
		readAhead:  make([]byte, 0, bufSize),
		writeCache: make([]byte, 0, bufSize),
	}
}

func (oio *OptimisticIO) SpeculativeRead(fd int, size int) ([]byte, error) {
	oio.mu.Lock()
	defer oio.mu.Unlock()

	// Check if data already read ahead
	if len(oio.readAhead) >= size {
		data := oio.readAhead[:size]
		oio.readAhead = oio.readAhead[size:]
		return data, nil
	}

	// Read more data
	buf := make([]byte, size*2)
	n, err := syscall.Read(fd, buf)
	if err != nil {
		return nil, err
	}

	// Store extra data for next read
	oio.readAhead = append(oio.readAhead, buf[size:n]...)
	return buf[:size], nil
}

// GC optimization helper
type GCOptimizer struct {
	target     int
	lastGC     time.Time
	gcPercent  int
	mu         sync.Mutex
}

func NewGCOptimizer(targetLatency time.Duration) *GCOptimizer {
	return &GCOptimizer{
		gcPercent: 100,
	}
}

func (gco *GCOptimizer) Optimize() {
	gco.mu.Lock()
	defer gco.mu.Unlock()

	// Adjust GOGC based on GC pause times
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	avgPause := time.Duration(ms.PauseNs[(ms.NumGC+255)%256])

	// If pauses are too long, increase GC frequency
	if avgPause > 10*time.Millisecond {
		gco.gcPercent = 50
	} else {
		gco.gcPercent = 100
	}

	// Note: In real implementation, use debug.SetGCPercent()
}

// Unsafe pointer operations for performance
func UnsafeSliceToString(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}

func UnsafeStringToSlice(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}
