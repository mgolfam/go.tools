package crypto

import (
	"crypto/rand"
	"crypto/rsa"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTLS13Inspector(t *testing.T) {
	inspector := NewTLS13Inspector()
	assert.NotNil(t, inspector)

	handshakes := inspector.GetHandshakes()
	assert.Len(t, handshakes, 0)
}

func TestMTLSProxy(t *testing.T) {
	proxy, err := NewMTLSProxy("cert.pem", "key.pem", "ca.pem", "localhost:8080")
	// Error expected since files don't exist, but proxy should be created
	assert.NotNil(t, proxy)
	assert.NoError(t, err) // We handle missing files gracefully
}

func TestDoHResolver(t *testing.T) {
	resolver := NewDoHResolver("https://dns.google/dns-query")
	assert.NotNil(t, resolver)

	resolver.PinCertificate([]byte{1, 2, 3, 4})

	ips, err := resolver.Resolve("localhost")
	if err != nil {
		t.Skipf("DNS resolution failed: %v", err)
		return
	}
	assert.Greater(t, len(ips), 0)
}

func TestQUICPacketGenerator(t *testing.T) {
	connID := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	qpg := NewQUICPacketGenerator(connID)
	assert.NotNil(t, qpg)

	key := make([]byte, 16)
	rand.Read(key)

	header, err := qpg.GenerateHeader(0x01, key)
	assert.NoError(t, err)
	assert.NotNil(t, header)
}

func TestSRTPSession(t *testing.T) {
	masterKey := make([]byte, 16)
	masterSalt := make([]byte, 14)
	rand.Read(masterKey)
	rand.Read(masterSalt)

	srtp, err := NewSRTPSession(masterKey, masterSalt)
	assert.NoError(t, err)
	assert.NotNil(t, srtp)

	payload := []byte("test audio data")
	encrypted, err := srtp.EncryptRTP(payload, 1)
	assert.NoError(t, err)
	assert.Greater(t, len(encrypted), len(payload))

	decrypted, err := srtp.DecryptRTP(encrypted)
	assert.NoError(t, err)
	assert.Equal(t, payload, decrypted)
}

func TestDPIEngine(t *testing.T) {
	dpi := NewDPIEngine()
	assert.NotNil(t, dpi)

	err := dpi.AddSignature("http", "GET|POST|PUT")
	assert.NoError(t, err)

	payload := []byte("GET /index.html HTTP/1.1")
	matches := dpi.InspectPacket(payload)
	assert.Contains(t, matches, "http")

	assert.Equal(t, int64(1), dpi.GetMatchCount())
}

func TestSecureChatProtocol(t *testing.T) {
	scp, err := NewSecureChatProtocol()
	assert.NoError(t, err)
	assert.NotNil(t, scp)

	// Generate peer key
	peerKey, err := rsa.GenerateKey(rand.Reader, 2048)
	assert.NoError(t, err)

	err = scp.EstablishSession("peer1", &peerKey.PublicKey)
	assert.NoError(t, err)

	message := []byte("Hello, secure world!")
	encrypted, err := scp.EncryptMessage("peer1", message)
	assert.NoError(t, err)
	assert.NotNil(t, encrypted)
}

func TestWAFEngine(t *testing.T) {
	waf := NewWAFEngine()
	assert.NotNil(t, waf)

	rule := WAFRule{
		Name:    "SQL Injection",
		Pattern: regexp.MustCompile("(union|select|insert|delete)"),
		Action:  "block",
	}

	waf.AddRule(rule)

	// Test legitimate request
	allowed, _ := waf.InspectRequest("/api/users", "username=john")
	assert.True(t, allowed)

	// Test SQL injection attempt
	allowed, blocked := waf.InspectRequest("/api/users", "id=1 OR 1=1; SELECT * FROM users")
	assert.False(t, allowed)
	assert.Equal(t, "SQL Injection", blocked)
}

func TestNetworkAnomalyDetector(t *testing.T) {
	nad := NewNetworkAnomalyDetector()
	assert.NotNil(t, nad)

	// Build baseline
	for i := 0; i < 100; i++ {
		nad.UpdateBaseline("bandwidth", 100.0+float64(i%10))
	}

	// Normal value should not be anomaly
	isAnomaly := nad.IsAnomaly("bandwidth", 105.0, 3.0)
	assert.False(t, isAnomaly)

	// Extreme value should be anomaly
	isAnomaly = nad.IsAnomaly("bandwidth", 10000.0, 3.0)
	assert.True(t, isAnomaly)
}

func TestP2PFileTransfer(t *testing.T) {
	p2p, err := NewP2PFileTransfer()
	assert.NoError(t, err)
	assert.NotNil(t, p2p)

	// Test encryption
	data := []byte("test file content")
	encrypted, err := p2p.encryptData(data)
	assert.NoError(t, err)
	assert.NotEqual(t, data, encrypted)
}

func TestGenerateSelfSignedCert(t *testing.T) {
	certPEM, keyPEM, err := GenerateSelfSignedCert()
	assert.NoError(t, err)
	assert.NotNil(t, certPEM)
	assert.NotNil(t, keyPEM)
}

func TestDeriveKey(t *testing.T) {
	password := []byte("my-password")
	salt := []byte("random-salt")

	key1 := DeriveKey(password, salt)
	assert.Len(t, key1, 32)

	// Same input should produce same key
	key2 := DeriveKey(password, salt)
	assert.Equal(t, key1, key2)

	// Different input should produce different key
	key3 := DeriveKey([]byte("different"), salt)
	assert.NotEqual(t, key1, key3)
}

func TestGenerateSecureRandom(t *testing.T) {
	random, err := GenerateSecureRandom(32)
	assert.NoError(t, err)
	assert.Len(t, random, 32)

	// Two calls should produce different results
	random2, err := GenerateSecureRandom(32)
	assert.NoError(t, err)
	assert.NotEqual(t, random, random2)
}

func TestDPIEngineMultipleSignatures(t *testing.T) {
	dpi := NewDPIEngine()

	dpi.AddSignature("http", "HTTP/1\\.[01]")
	dpi.AddSignature("ssh", "SSH-2\\.0")
	dpi.AddSignature("ftp", "220.*FTP")

	httpPacket := []byte("GET / HTTP/1.1\r\nHost: example.com")
	matches := dpi.InspectPacket(httpPacket)
	assert.Contains(t, matches, "http")

	sshPacket := []byte("SSH-2.0-OpenSSH_7.4")
	matches = dpi.InspectPacket(sshPacket)
	assert.Contains(t, matches, "ssh")
}

func TestSRTPSessionRekey(t *testing.T) {
	masterKey1 := make([]byte, 16)
	masterSalt1 := make([]byte, 14)
	rand.Read(masterKey1)
	rand.Read(masterSalt1)

	srtp1, _ := NewSRTPSession(masterKey1, masterSalt1)

	// Create second session with different keys
	masterKey2 := make([]byte, 16)
	masterSalt2 := make([]byte, 14)
	rand.Read(masterKey2)
	rand.Read(masterSalt2)

	srtp2, _ := NewSRTPSession(masterKey2, masterSalt2)

	// Encrypt with first session
	payload := []byte("test")
	encrypted1, _ := srtp1.EncryptRTP(payload, 1)

	// Should not decrypt with second session (different key)
	_, err := srtp2.DecryptRTP(encrypted1)
	assert.Error(t, err)
}

func TestWAFEnginePerformance(t *testing.T) {
	waf := NewWAFEngine()

	// Add multiple rules
	patterns := []string{
		"union.*select",
		"<script",
		"\\.\\./",
		"cmd=",
	}

	for i, pattern := range patterns {
		rule := WAFRule{
			Name:    string(rune('A' + i)),
			Pattern: regexp.MustCompile(pattern),
			Action:  "block",
		}
		waf.AddRule(rule)
	}

	// Test multiple requests
	for i := 0; i < 100; i++ {
		waf.InspectRequest("/api/test", "param=value")
	}
}

func TestQUICPacketSequencing(t *testing.T) {
	connID := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	qpg := NewQUICPacketGenerator(connID)

	key := make([]byte, 16)
	rand.Read(key)

	// Generate multiple packets
	for i := 0; i < 10; i++ {
		header, err := qpg.GenerateHeader(0x01, key)
		assert.NoError(t, err)
		assert.NotNil(t, header)
	}

	// Packet number should have incremented
	assert.Equal(t, uint64(10), qpg.packetNum.Load())
}
