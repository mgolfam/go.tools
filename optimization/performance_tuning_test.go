package optimization

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLoadShedder(t *testing.T) {
	ls := NewLoadShedder(10, StrategyRejectNew)
	assert.NotNil(t, ls)

	// Acquire up to max
	for i := 0; i < 10; i++ {
		acquired := ls.Acquire()
		assert.True(t, acquired)
	}

	// 11th should fail
	acquired := ls.Acquire()
	assert.False(t, acquired)

	// Release one
	ls.Release()
	assert.Equal(t, int64(9), ls.CurrentLoad())

	// Adjust limit
	ls.AdjustLimit(20)
}

func TestBatchedIO(t *testing.T) {
	config := &BatchConfig{
		MinSize:    1,
		MaxSize:    10,
		MaxLatency: 100 * time.Millisecond,
	}
	config.CurrentSize.Store(5)

	bio := NewBatchedIO(config)
	assert.NotNil(t, bio)

	// Write some data
	for i := 0; i < 5; i++ {
		bio.Write([]byte("test data"))
	}

	// Give time to process
	time.Sleep(150 * time.Millisecond)
}

func TestCPUAffinityManager(t *testing.T) {
	cam := NewCPUAffinityManager()
	assert.NotNil(t, cam)

	err := cam.PinToCPU(1, 0)
	assert.NoError(t, err)

	cpuID, exists := cam.GetAffinity(1)
	assert.True(t, exists)
	assert.Equal(t, 0, cpuID)

	cam.UnpinCPU(1)
	_, exists = cam.GetAffinity(1)
	assert.False(t, exists)
}

func TestThroughputOptimizer(t *testing.T) {
	to := NewThroughputOptimizer()
	assert.NotNil(t, to)

	params := to.OptimizeFor("high-throughput")
	assert.Greater(t, len(params), 0)

	allParams := to.GetParams()
	assert.Greater(t, len(allParams), 0)
}

func TestCongestionForecast(t *testing.T) {
	cf := NewCongestionForecast(0.5, 100.0)
	assert.NotNil(t, cf)

	// Update with values
	cf.Update(50.0)
	cf.Update(60.0)
	cf.Update(70.0)

	predicted := cf.Predict()
	assert.Greater(t, predicted, 0.0)

	congested := cf.IsCongested()
	assert.False(t, congested)

	min, max, avg := cf.GetStats()
	assert.Equal(t, 50.0, min)
	assert.Equal(t, 70.0, max)
	assert.Greater(t, avg, 0.0)
}

func TestProfiler(t *testing.T) {
	p := NewProfiler()
	assert.NotNil(t, p)

	p.Start()
	p.Sample("func1", 100*time.Millisecond)
	p.Sample("func2", 50*time.Millisecond)
	p.Sample("func1", 150*time.Millisecond)
	p.Stop()

	samples := p.GetSamples()
	assert.Len(t, samples, 3)

	flamegraph := p.GenerateFlamegraph()
	assert.Equal(t, 250*time.Millisecond, flamegraph["func1"])
	assert.Equal(t, 50*time.Millisecond, flamegraph["func2"])
}

func TestRingBuffer(t *testing.T) {
	rb := NewRingBuffer(10)
	assert.NotNil(t, rb)

	// Push items
	for i := 0; i < 5; i++ {
		ok := rb.Push(i)
		assert.True(t, ok)
	}

	assert.Equal(t, uint64(5), rb.Size())

	// Pop items
	for i := 0; i < 5; i++ {
		item, ok := rb.Pop()
		assert.True(t, ok)
		assert.NotNil(t, item)
	}

	assert.Equal(t, uint64(0), rb.Size())
}

func TestShardedState(t *testing.T) {
	ss := NewShardedState[string, int](16)
	assert.NotNil(t, ss)

	ss.Set("key1", 100)
	ss.Set("key2", 200)

	val, ok := ss.Get("key1")
	assert.True(t, ok)
	assert.Equal(t, 100, val)

	ss.Delete("key1")
	_, ok = ss.Get("key1")
	assert.False(t, ok)
}

func TestLRUCache(t *testing.T) {
	cache := NewLRUCache[string, int](3)
	assert.NotNil(t, cache)

	cache.Put("key1", 1)
	cache.Put("key2", 2)
	cache.Put("key3", 3)

	assert.Equal(t, 3, cache.Size())

	val, ok := cache.Get("key1")
	assert.True(t, ok)
	assert.Equal(t, 1, val)

	// Adding 4th item should evict least recently used
	cache.Put("key4", 4)
	assert.Equal(t, 3, cache.Size())

	// key2 should be evicted
	_, ok = cache.Get("key2")
	assert.False(t, ok)
}

func TestStreamParser(t *testing.T) {
	sp := NewStreamParser(1024)
	assert.NotNil(t, sp)

	data := []byte("line1\nline2\nline3\n")
	frames := sp.Parse(data)
	assert.Len(t, frames, 3)

	sp.Reset()
	assert.Equal(t, 0, sp.BufferSize())
}

func TestMemoryPool(t *testing.T) {
	mp := NewMemoryPool(1024)
	assert.NotNil(t, mp)

	buf := mp.Get()
	assert.Len(t, buf, 1024)

	mp.Put(buf)

	// Get should reuse
	buf2 := mp.Get()
	assert.Len(t, buf2, 1024)
}

func TestBytesToString(t *testing.T) {
	data := []byte("hello")
	str := BytesToString(data)
	assert.Equal(t, "hello", str)
}

func TestStringToBytes(t *testing.T) {
	str := "hello"
	data := StringToBytes(str)
	assert.Equal(t, []byte("hello"), data)
}

func TestFastHash(t *testing.T) {
	data := []byte("test data")
	hash := FastHash(data)
	assert.Greater(t, hash, uint64(0))

	// Same data should produce same hash
	hash2 := FastHash(data)
	assert.Equal(t, hash, hash2)
}

func TestBenchmark(t *testing.T) {
	result := Benchmark(func() {
		_ = 1 + 1
	}, 1000)

	assert.Equal(t, int64(1000), result.Operations)
	assert.Greater(t, result.OpsPerSec, 0.0)
}
