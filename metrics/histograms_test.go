package metrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLatencyHistogram(t *testing.T) {
	histogram := NewLatencyHistogram(10)

	// Add samples
	histogram.Observe(10.0)
	histogram.Observe(20.0)
	histogram.Observe(30.0)
	histogram.Observe(40.0)
	histogram.Observe(50.0)

	assert.Equal(t, uint64(5), histogram.Count())
	assert.Equal(t, 30.0, histogram.Mean())
	assert.Equal(t, 10.0, histogram.Min())
	assert.Equal(t, 50.0, histogram.Max())

	// Test quantiles
	p95 := histogram.Quantile(0.95)
	assert.Greater(t, p95, 0.0)
}

func TestSlidingWindow(t *testing.T) {
	window := NewSlidingWindow(time.Minute, 10)

	window.Add(10.0)
	window.Add(20.0)
	window.Add(30.0)

	avg := window.Average()
	assert.Equal(t, 20.0, avg)
}

func TestEWMA(t *testing.T) {
	ewma := NewEWMA(0.5)

	ewma.Update(10.0)
	assert.Equal(t, 5.0, ewma.Value()) // 0.5 * 10 + 0.5 * 0

	ewma.Update(20.0)
	value := ewma.Value()
	assert.Greater(t, value, 5.0)
	assert.Less(t, value, 20.0)
}

func TestCardinalityAwareNaming(t *testing.T) {
	naming := NewCardinalityAwareNaming()

	naming.SetLabelAllowlist("test.metric", []string{"prod", "dev"}, 5)

	labels := map[string]string{
		"env": "prod",
		"region": "us-east-1",
	}

	valid, err := naming.Validate("test.metric", labels)
	assert.NoError(t, err)
	assert.True(t, valid)
}

func TestMetricPushGateway(t *testing.T) {
	gateway := NewMetricPushGateway(4, 1000)
	gateway.Start()

	metric := &Metric{
		Name:      "test.metric",
		Value:     42.0,
		Labels:    map[string]string{"env": "test"},
		Timestamp: time.Now(),
	}

	err := gateway.Push(metric)
	assert.NoError(t, err)
}

func TestPerformanceMetrics(t *testing.T) {
	pm := NewPerformanceMetrics()

	pm.RecordAirportBooking("LAX", 500.0, 123.45)
	pm.RecordAirportBooking("LAX", 600.0, 150.0)

	metrics := pm.GetAirportMetrics("LAX")
	assert.NotNil(t, metrics)
	assert.Equal(t, uint64(2), metrics.Bookings)
	assert.Equal(t, 1100.0, metrics.Revenue)
}
