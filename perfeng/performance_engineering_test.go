package perfeng

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestZeroCopyTCP(t *testing.T) {
	zc := NewZeroCopyTCP(1)
	assert.NotNil(t, zc)
}

func TestPacketSniffer(t *testing.T) {
	sniffer, err := NewPacketSniffer("lo", 4)
	if err != nil {
		t.Skipf("Skipping packet sniffer test (requires permissions): %v", err)
		return
	}
	defer sniffer.Stop()

	assert.NotNil(t, sniffer)
	assert.Equal(t, 4, sniffer.workers)
}

func TestConnectionScheduler(t *testing.T) {
	scheduler, err := NewConnectionScheduler()
	if err != nil {
		t.Skipf("Skipping connection scheduler test: %v", err)
		return
	}

	assert.NotNil(t, scheduler)
	assert.Greater(t, scheduler.epollFd, 0)
}

func TestMemoryPoolAllocator(t *testing.T) {
	mpa := NewMemoryPoolAllocator()
	assert.NotNil(t, mpa)

	// Allocate small buffer
	buf := mpa.Alloc(100)
	assert.GreaterOrEqual(t, len(buf), 100)

	// Free it
	mpa.Free(buf)

	// Allocate large buffer
	largeBuf := mpa.Alloc(10000)
	assert.GreaterOrEqual(t, len(largeBuf), 10000)
}

func TestAdaptiveBatcher(t *testing.T) {
	batcher := NewAdaptiveBatcher(10, 100, 100*time.Millisecond)
	assert.NotNil(t, batcher)

	initialSize := batcher.GetBatchSize()
	assert.Equal(t, int32(10), initialSize)

	// Low latency should increase batch size
	batcher.AdjustSize(10 * time.Millisecond)
	assert.Greater(t, batcher.GetBatchSize(), initialSize)

	// High latency should decrease batch size
	batcher.AdjustSize(200 * time.Millisecond)
	// Size might have changed
}

func TestLatencyProfiler(t *testing.T) {
	profiler := NewLatencyProfiler()
	assert.NotNil(t, profiler)

	profiler.RecordStage("network", 10*time.Millisecond)
	profiler.RecordStage("network", 20*time.Millisecond)
	profiler.RecordStage("network", 15*time.Millisecond)

	min, max, avg := profiler.GetStats("network")
	assert.Equal(t, 10*time.Millisecond, min)
	assert.Equal(t, 20*time.Millisecond, max)
	assert.Equal(t, 15*time.Millisecond, avg)
}

func TestTailDropQueue(t *testing.T) {
	queue := NewTailDropQueue(10)
	assert.NotNil(t, queue)

	// Enqueue items
	for i := 0; i < 10; i++ {
		err := queue.Enqueue([]byte{byte(i)})
		assert.NoError(t, err)
	}

	// 11th item should be dropped
	err := queue.Enqueue([]byte{10})
	assert.Error(t, err)

	// Dequeue items
	for i := 0; i < 10; i++ {
		packet, err := queue.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, byte(i), packet[0])
	}
}

func TestREDQueue(t *testing.T) {
	queue := NewREDQueue(100, 20, 80)
	assert.NotNil(t, queue)

	// Enqueue below min threshold - all should succeed
	for i := 0; i < 15; i++ {
		err := queue.Enqueue([]byte{byte(i)})
		assert.NoError(t, err)
	}
}

func TestReusePortServer(t *testing.T) {
	server, err := NewReusePortServer("127.0.0.1:0")
	if err != nil {
		t.Skipf("Skipping SO_REUSEPORT test: %v", err)
		return
	}

	assert.NotNil(t, server)
	assert.Greater(t, len(server.listeners), 0)
}

func TestOptimisticIO(t *testing.T) {
	oio := NewOptimisticIO(4096)
	assert.NotNil(t, oio)
	assert.Equal(t, 4096, cap(oio.readAhead))
}

func TestGCOptimizer(t *testing.T) {
	gco := NewGCOptimizer(10 * time.Millisecond)
	assert.NotNil(t, gco)

	gco.Optimize()
	// GC optimization should complete without error
}

func TestUnsafeSliceToString(t *testing.T) {
	data := []byte("hello world")
	str := UnsafeSliceToString(data)
	assert.Equal(t, "hello world", str)
}

func TestUnsafeStringToSlice(t *testing.T) {
	str := "hello world"
	data := UnsafeStringToSlice(str)
	assert.Equal(t, []byte("hello world"), data)
}

func TestMemoryPoolReuseIntegration(t *testing.T) {
	mpa := NewMemoryPoolAllocator()

	// Allocate and free multiple times
	for i := 0; i < 100; i++ {
		buf := mpa.Alloc(128)
		assert.GreaterOrEqual(t, len(buf), 128)
		mpa.Free(buf)
	}
}

func TestAdaptiveBatcherEdgeCases(t *testing.T) {
	batcher := NewAdaptiveBatcher(5, 50, 100*time.Millisecond)

	// Test minimum boundary
	for i := 0; i < 10; i++ {
		batcher.AdjustSize(1 * time.Second)
	}
	assert.Equal(t, int32(5), batcher.GetBatchSize())

	// Test maximum boundary
	for i := 0; i < 10; i++ {
		batcher.AdjustSize(1 * time.Nanosecond)
	}
	assert.Equal(t, int32(50), batcher.GetBatchSize())
}
