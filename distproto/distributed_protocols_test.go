package distproto

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRaftNode(t *testing.T) {
	peers := []string{"node2", "node3"}
	node := NewRaftNode("node1", peers)
	assert.NotNil(t, node)
	assert.Equal(t, Follower, node.GetState())

	// Test RequestVote
	granted := node.RequestVote(1, "node2")
	assert.True(t, granted)

	// Test election
	node.StartElection()
	assert.Equal(t, Leader, node.GetState())
}

func TestKVStore(t *testing.T) {
	nodes := []string{"node1", "node2", "node3"}
	store := NewKVStore(nodes, 2)
	assert.NotNil(t, store)

	err := store.Put("key1", []byte("value1"))
	assert.NoError(t, err)

	val, err := store.Get("key1")
	assert.NoError(t, err)
	assert.Equal(t, []byte("value1"), val)

	_, err = store.Get("nonexistent")
	assert.Error(t, err)
}

func TestBinaryRPC(t *testing.T) {
	rpc := NewBinaryRPC()
	assert.NotNil(t, rpc)

	// Register a handler
	rpc.Register("echo", func(params []byte) ([]byte, error) {
		return params, nil
	})

	assert.Contains(t, rpc.handlers, "echo")
}

func TestGossipProtocol(t *testing.T) {
	gp := NewGossipProtocol("node1")
	assert.NotNil(t, gp)

	member := &Member{
		ID:      "node2",
		Address: "localhost:8001",
		Status:  Alive,
	}

	gp.Join(member)

	members := gp.GetMembers()
	assert.Len(t, members, 1)

	gp.Gossip()

	// Test failure detection
	time.Sleep(10 * time.Millisecond)
	gp.DetectFailures(1 * time.Millisecond)

	members = gp.GetMembers()
	assert.Equal(t, Suspected, members[0].Status)
}

func TestConsistentHashRing(t *testing.T) {
	nodes := []string{"node1", "node2", "node3"}
	ring := NewConsistentHashRing(nodes, 3)
	assert.NotNil(t, ring)

	// Same key should always map to same node
	node1 := ring.GetNode("key1")
	node2 := ring.GetNode("key1")
	assert.Equal(t, node1, node2)

	// Different keys may map to different nodes
	node3 := ring.GetNode("key2")
	assert.NotEmpty(t, node3)
}

func TestDistributedRateLimiter(t *testing.T) {
	nodes := []string{"node1", "node2", "node3"}
	limiter := NewDistributedRateLimiter(nodes)
	assert.NotNil(t, limiter)

	// First requests should be allowed
	for i := 0; i < 10; i++ {
		allowed := limiter.Allow("client1", 10)
		assert.True(t, allowed)
	}

	// 11th request should be denied
	allowed := limiter.Allow("client1", 10)
	assert.False(t, allowed)
}

func TestServiceMeshProxy(t *testing.T) {
	proxy := NewServiceMeshProxy()
	assert.NotNil(t, proxy)

	proxy.AddUpstream("api", "localhost:8080")
	assert.Contains(t, proxy.upstreams, "api")
}

func TestLoadBalancer(t *testing.T) {
	backends := []string{"localhost:8001", "localhost:8002"}
	lb := NewLoadBalancer(backends)
	assert.NotNil(t, lb)
	assert.Len(t, lb.backends, 2)

	// All backends should start healthy
	for _, backend := range lb.backends {
		assert.True(t, backend.Healthy.Load())
	}
}

func TestNATTraversal(t *testing.T) {
	nt := NewNATTraversal("stun.example.com:3478")
	assert.NotNil(t, nt)

	err := nt.DiscoverPublicAddress()
	assert.NoError(t, err)
	assert.NotNil(t, nt.publicIP)
}

func TestDHT(t *testing.T) {
	dht := NewDHT()
	assert.NotNil(t, dht)

	dht.Store("key1", "value1")
	values := dht.Find("key1")
	assert.Contains(t, values, "value1")
}

func TestP2PNetwork(t *testing.T) {
	p2p := NewP2PNetwork()
	assert.NotNil(t, p2p)
	assert.NotNil(t, p2p.dht)
}

func TestFrameEncoding(t *testing.T) {
	frame := &Frame{
		Type: 0x01,
		Data: []byte("test data"),
	}

	encoded := EncodeFrame(frame)
	assert.NotNil(t, encoded)

	decoded, err := DecodeFrame(encoded)
	assert.NoError(t, err)
	assert.Equal(t, frame.Type, decoded.Type)
	assert.Equal(t, frame.Data, decoded.Data)
}

func TestCircuitBreaker(t *testing.T) {
	cb := NewCircuitBreaker(3, time.Second)
	assert.NotNil(t, cb)

	// Successful calls should work
	err := cb.Call(func() error {
		return nil
	})
	assert.NoError(t, err)

	// Fail 3 times to open circuit
	for i := 0; i < 3; i++ {
		cb.Call(func() error {
			return assert.AnError
		})
	}

	// Circuit should be open
	assert.Equal(t, int32(1), cb.state.Load())

	// Next call should fail immediately
	err = cb.Call(func() error {
		return nil
	})
	assert.Error(t, err)
}

func TestRetryWithBackoff(t *testing.T) {
	attempts := 0

	err := RetryWithBackoff(func() error {
		attempts++
		if attempts < 3 {
			return assert.AnError
		}
		return nil
	}, 5, 10*time.Millisecond)

	assert.NoError(t, err)
	assert.Equal(t, 3, attempts)
}

func TestRaftLogAppend(t *testing.T) {
	node := NewRaftNode("node1", []string{"node2"})

	entries := []LogEntry{
		{Term: 1, Index: 1, Command: []byte("cmd1")},
		{Term: 1, Index: 2, Command: []byte("cmd2")},
	}

	success := node.AppendEntries(1, "leader", entries)
	assert.True(t, success)
	assert.Len(t, node.log, 2)
}

func TestConsistentHashNodeAddition(t *testing.T) {
	nodes := []string{"node1", "node2"}
	ring := NewConsistentHashRing(nodes, 3)

	node1 := ring.GetNode("key1")
	assert.NotEmpty(t, node1)

	// Add new node
	ring.AddNode("node3")

	// Key might map to different node after adding
	node2 := ring.GetNode("key1")
	assert.NotEmpty(t, node2)

	// But should be deterministic
	node3 := ring.GetNode("key1")
	assert.Equal(t, node2, node3)
}
