package runtime

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestStackInspector(t *testing.T) {
	si := NewStackInspector()
	assert.NotNil(t, si)

	si.InspectGoroutine(1)
	events := si.GetEvents()
	assert.Len(t, events, 1)
}

func TestSchedulerVisualizer(t *testing.T) {
	sv := NewSchedulerVisualizer()
	assert.NotNil(t, sv)

	sv.Capture()
	states := sv.GetStates()
	assert.Len(t, states, 1)
	assert.Greater(t, states[0].NumGoroutines, 0)
}

func TestSchedulerVisualizerStart(t *testing.T) {
	sv := NewSchedulerVisualizer()
	stop := sv.Start(10 * time.Millisecond)

	time.Sleep(50 * time.Millisecond)
	close(stop)

	states := sv.GetStates()
	assert.Greater(t, len(states), 2)
}

func TestCustomGC(t *testing.T) {
	gc := NewCustomGC()
	assert.NotNil(t, gc)

	gc.Collect()
	stats := gc.GetStats()
	assert.GreaterOrEqual(t, stats.NumGC, uint32(0))
}

func TestLeakDetector(t *testing.T) {
	ld := NewLeakDetector()
	assert.NotNil(t, ld)

	ld.TakeSnapshot()
	snapshots := ld.GetSnapshots()
	assert.Len(t, snapshots, 1)

	// Should not detect leaks with low threshold
	leaked := ld.DetectLeaks(1000)
	assert.False(t, leaked)
}

func TestRaceDetector(t *testing.T) {
	rd := NewRaceDetector()
	assert.NotNil(t, rd)

	event1 := rd.RecordEvent("location1")
	event2 := rd.RecordEvent("location2")

	// Events recorded close in time should be potential race
	race := rd.CheckRace(event1, event2)
	assert.True(t, race)
}

func TestFragmentationProfiler(t *testing.T) {
	fp := NewFragmentationProfiler()
	assert.NotNil(t, fp)

	fp.Profile()
	stats := fp.GetStats()
	assert.Len(t, stats, 1)
	assert.GreaterOrEqual(t, stats[0].Fragmentation, 0.0)
}

func TestGoroutinePool(t *testing.T) {
	pool := NewGoroutinePool(4)
	assert.NotNil(t, pool)

	executed := false
	pool.Submit(func() {
		executed = true
	})

	time.Sleep(100 * time.Millisecond)
	pool.Stop()

	assert.True(t, executed)
}

func TestAllocationTracer(t *testing.T) {
	at := NewAllocationTracer()
	assert.NotNil(t, at)

	at.TraceAllocation(1024)
	allocs := at.GetAllocations()
	assert.Len(t, allocs, 1)
	assert.Equal(t, uintptr(1024), allocs[0].Size)

	at.Disable()
	at.TraceAllocation(2048)
	allocs = at.GetAllocations()
	assert.Len(t, allocs, 1) // Should still be 1 since disabled
}

func TestBinaryAnalyzer(t *testing.T) {
	ba := NewBinaryAnalyzer()
	assert.NotNil(t, ba)

	testFunc := func() {}
	ba.AnalyzeFunction("testFunc", testFunc)

	symbols := ba.GetSymbolTable()
	assert.Contains(t, symbols, "testFunc")
}

func TestGCPressureSimulator(t *testing.T) {
	gps := NewGCPressureSimulator()
	assert.NotNil(t, gps)

	gps.SimulatePressure(1024, 50*time.Millisecond)

	stats := gps.GetStats()
	assert.Len(t, stats, 1)
	assert.Greater(t, stats[0].AllocationsPerSec, 0.0)
}

func TestGetGoroutineID(t *testing.T) {
	id := GetGoroutineID()
	assert.Greater(t, id, uint64(0))
}
