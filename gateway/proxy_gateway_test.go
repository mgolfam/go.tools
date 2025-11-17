package gateway

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestL7ReverseProxy(t *testing.T) {
	proxy := NewL7ReverseProxy()
	assert.NotNil(t, proxy)

	route := &Route{
		Path:    "/api",
		Method:  "GET",
		Backend: "backend1",
	}

	proxy.AddRoute(route)
	assert.Len(t, proxy.routes, 1)
}

func TestCachingProxy(t *testing.T) {
	proxy := NewCachingProxy("http://backend:8080", 16, 60000000000)
	assert.NotNil(t, proxy)

	proxy.cache.Set("key1", []byte("value1"), 60000000000)
	value, exists := proxy.cache.Get("key1")
	assert.True(t, exists)
	assert.Equal(t, []byte("value1"), value)
}

func TestGeoLoadBalancer(t *testing.T) {
	glb := NewGeoLoadBalancer()
	assert.NotNil(t, glb)
}

func TestWAF(t *testing.T) {
	waf := NewWAF()
	assert.NotNil(t, waf)

	rule := &WAFRule{
		ID:       "rule1",
		Type:     AttackSQLi,
		Pattern:  "select.*from",
		Action:   ActionBlock,
		Severity: 5,
	}

	waf.AddRule(rule)
	assert.Len(t, waf.rules, 1)
}

func TestThrottler(t *testing.T) {
	throttler := NewThrottler(100, 200)
	assert.NotNil(t, throttler)

	allowed := throttler.Allow("client1")
	assert.True(t, allowed)
}
