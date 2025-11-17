package distributed

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDistributedWAL(t *testing.T) {
	wal := NewDistributedWAL(1) // Quorum of 1 for testing
	assert.NotNil(t, wal)

	entry, err := wal.Append([]byte("test data"), 1)
	assert.NoError(t, err)
	assert.NotNil(t, entry)
}

func TestMVCCStore(t *testing.T) {
	store := NewMVCCStore()
	assert.NotNil(t, store)

	err := store.Put("key1", []byte("value1"))
	assert.NoError(t, err)

	value, err := store.Get("key1")
	assert.NoError(t, err)
	assert.Equal(t, []byte("value1"), value)
}

func TestDistributedFS(t *testing.T) {
	dfs := NewDistributedFS()
	assert.NotNil(t, dfs)

	err := dfs.WriteFile("/test.txt", []byte("file content"))
	assert.NoError(t, err)
}

func TestCRDTStore(t *testing.T) {
	store := NewCRDTStore()
	assert.NotNil(t, store)

	store.IncrementCounter("counter1", "replica1", 5)
	count := store.GetCounter("counter1")
	assert.Equal(t, int64(5), count)
}

func TestDistributedScheduler(t *testing.T) {
	scheduler := NewDistributedScheduler()
	assert.NotNil(t, scheduler)

	job := &Job{
		ID:       "job1",
		Priority: 1,
		Resources: JobResources{CPUCores: 2, MemoryMB: 1024},
	}

	err := scheduler.ScheduleJob(job)
	assert.NoError(t, err)
}
