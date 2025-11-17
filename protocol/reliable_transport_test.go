package protocol

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReliableTransport(t *testing.T) {
	rt := NewReliableTransport()
	assert.NotNil(t, rt)

	conn, err := rt.Connect("test-conn")
	assert.NoError(t, err)
	assert.Equal(t, "test-conn", conn.ID)
}

func TestStreamingProtocol(t *testing.T) {
	sp := NewStreamingProtocol(1024)
	assert.NotNil(t, sp)

	stream, err := sp.CreateStream("stream-1", 100)
	assert.NoError(t, err)
	assert.Equal(t, "stream-1", stream.ID)
}

func TestFECEncoder(t *testing.T) {
	fec := NewFECEncoder(4, 2, 64)
	assert.NotNil(t, fec)

	data := make([]byte, 256) // Use data size matching shards
	copy(data, []byte("test data for FEC encoding"))
	shards, err := fec.Encode(data)
	assert.NoError(t, err)
	assert.GreaterOrEqual(t, len(shards), 4)
}

func TestHTBScheduler(t *testing.T) {
	htb := NewHTBScheduler(1000000, 2000000)
	assert.NotNil(t, htb)

	err := htb.AddClass(2, 1, 500000, 1000000, 1)
	assert.NoError(t, err)
}

func TestMultipathTransport(t *testing.T) {
	mpt := NewMultipathTransport(PolicyLowestRTT)
	assert.NotNil(t, mpt)

	err := mpt.AddSubflow("subflow-1", "192.168.1.1:5000", "192.168.2.1:5000")
	assert.NoError(t, err)
}
