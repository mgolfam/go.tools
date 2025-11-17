package cloud

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestTracingCollector(t *testing.T) {
	tc := NewTracingCollector()
	assert.NotNil(t, tc)

	span := tc.StartSpan("trace1", "span1", "test-operation")
	assert.NotNil(t, span)
	assert.Equal(t, "trace1", span.TraceID)

	tc.EndSpan(span)
	assert.False(t, span.EndTime.IsZero())

	trace := tc.GetTrace("trace1")
	assert.NotNil(t, trace)
	assert.Len(t, trace.Spans, 1)
}

func TestServiceRegistry(t *testing.T) {
	sr := NewServiceRegistry(5 * time.Second)
	assert.NotNil(t, sr)

	instance := &ServiceInstance{
		ID:       "inst1",
		Address:  "192.168.1.1",
		Port:     8080,
		Metadata: make(map[string]string),
	}

	sr.Register("api-service", instance)

	instances := sr.Discover("api-service")
	assert.Len(t, instances, 1)

	err := sr.Heartbeat("api-service", "inst1")
	assert.NoError(t, err)
}

func TestRateLimiter(t *testing.T) {
	rl := NewRateLimiter(10, time.Second)
	assert.NotNil(t, rl)

	// First requests should be allowed
	for i := 0; i < 10; i++ {
		allowed := rl.Allow("client1")
		assert.True(t, allowed)
	}

	// 11th request should be denied
	allowed := rl.Allow("client1")
	assert.False(t, allowed)
}

func TestAPIGateway(t *testing.T) {
	ag := NewAPIGateway(100, time.Second)
	assert.NotNil(t, ag)

	route := &Route{
		Path:    "/api/v1/users",
		Backend: "user-service:8080",
		Method:  "GET",
	}

	ag.AddRoute(route)

	err := ag.HandleRequest("GET", "/api/v1/users", "client1")
	assert.NoError(t, err)
}

func TestLockManager(t *testing.T) {
	lm := NewLockManager()
	assert.NotNil(t, lm)

	// Acquire lock
	acquired, err := lm.Acquire("resource1", "owner1", 5*time.Second)
	assert.NoError(t, err)
	assert.True(t, acquired)

	// Try to acquire again - should fail
	acquired, err = lm.Acquire("resource1", "owner2", 5*time.Second)
	assert.NoError(t, err)
	assert.False(t, acquired)

	// Extend lock
	err = lm.Extend("resource1", "owner1", 10*time.Second)
	assert.NoError(t, err)

	// Release lock
	err = lm.Release("resource1", "owner1")
	assert.NoError(t, err)
}

func TestObjectStorage(t *testing.T) {
	os := NewObjectStorage()
	assert.NotNil(t, os)

	err := os.CreateBucket("test-bucket")
	assert.NoError(t, err)

	err = os.PutObject("test-bucket", "test-key", []byte("test data"))
	assert.NoError(t, err)

	obj, err := os.GetObject("test-bucket", "test-key")
	assert.NoError(t, err)
	assert.NotNil(t, obj)
	assert.Equal(t, []byte("test data"), obj.Data)
}

func TestMVCCEngine(t *testing.T) {
	me := NewMVCCEngine()
	assert.NotNil(t, me)

	version1 := me.Put("key1", []byte("value1"))
	assert.Greater(t, version1, uint64(0))

	version2 := me.Put("key1", []byte("value2"))
	assert.Greater(t, version2, version1)

	// Get old version
	value, err := me.Get("key1", version1)
	assert.NoError(t, err)
	assert.Equal(t, []byte("value1"), value)

	// Get new version
	value, err = me.Get("key1", version2)
	assert.NoError(t, err)
	assert.Equal(t, []byte("value2"), value)
}

func TestScheduler(t *testing.T) {
	s := NewScheduler()
	assert.NotNil(t, s)

	node := &Node{
		ID:        "node1",
		Capacity:  10,
		Available: 10,
	}

	s.RegisterNode(node)

	job := &Job{
		ID:       "job1",
		Priority: 1,
	}

	s.SubmitJob(job)
	s.Schedule()

	err := s.CompleteJob("job1")
	assert.NoError(t, err)
}

func TestCheckpointManager(t *testing.T) {
	cm := NewCheckpointManager()
	assert.NotNil(t, cm)

	data := map[string][]byte{
		"key1": []byte("value1"),
		"key2": []byte("value2"),
	}

	err := cm.CreateSnapshot("snap1", data)
	assert.NoError(t, err)

	snapshot, err := cm.RestoreSnapshot("snap1")
	assert.NoError(t, err)
	assert.NotNil(t, snapshot)
	assert.Equal(t, "snap1", snapshot.ID)
}

func TestMessageQueue(t *testing.T) {
	mq := NewMessageQueue()
	assert.NotNil(t, mq)

	mq.CreateTopic("test-topic", 3)

	msg := &Message{
		ID:        "msg1",
		Topic:     "test-topic",
		Partition: 0,
		Data:      []byte("test message"),
	}

	err := mq.Produce(msg)
	assert.NoError(t, err)

	retrieved, err := mq.Consume("test-topic", 0, 1)
	assert.NoError(t, err)
	assert.NotNil(t, retrieved)
	assert.Equal(t, "msg1", retrieved.ID)
}

func TestTokenBucket(t *testing.T) {
	tb := NewTokenBucket(10, 5)
	assert.NotNil(t, tb)

	// Should have initial capacity
	allowed := tb.Take(5)
	assert.True(t, allowed)

	available := tb.Available()
	assert.Equal(t, int64(5), available)
}

func TestGlobalRateLimiter(t *testing.T) {
	grl := NewGlobalRateLimiter()
	assert.NotNil(t, grl)

	grl.CreateLimiter("api", 100, 10)

	allowed := grl.Allow("api", 10)
	assert.True(t, allowed)
}

func TestSpanMarshalJSON(t *testing.T) {
	span := &Span{
		TraceID:   "trace1",
		SpanID:    "span1",
		Operation: "test-op",
		StartTime: time.Now(),
		EndTime:   time.Now(),
		Tags:      make(map[string]string),
	}

	data, err := span.MarshalJSON()
	assert.NoError(t, err)
	assert.NotNil(t, data)
}

func TestMessageQueueCleanup(t *testing.T) {
	mq := NewMessageQueue()
	mq.CreateTopic("test-topic", 1)

	// Add old message
	msg := &Message{
		ID:        "old-msg",
		Topic:     "test-topic",
		Partition: 0,
		Data:      []byte("old data"),
	}
	mq.Produce(msg)

	// Cleanup messages older than 1 nanosecond (should remove all)
	time.Sleep(10 * time.Millisecond)
	mq.Cleanup("test-topic", 1*time.Nanosecond)

	// Try to consume - should not find the message
	_, err := mq.Consume("test-topic", 0, 1)
	assert.Error(t, err)
}
