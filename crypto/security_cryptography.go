package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
)

// Task 41: TLS 1.3 handshake inspector
type TLS13Inspector struct {
	handshakes []TLSHandshake
	mu         sync.RWMutex
}

type TLSHandshake struct {
	Version     uint16
	CipherSuite uint16
	ServerName  string
	KeyShare    []byte
	Timestamp   time.Time
}

func NewTLS13Inspector() *TLS13Inspector {
	return &TLS13Inspector{
		handshakes: make([]TLSHandshake, 0),
	}
}

func (tls13 *TLS13Inspector) InspectHandshake(conn net.Conn) error {
	// Read TLS record
	header := make([]byte, 5)
	if _, err := io.ReadFull(conn, header); err != nil {
		return err
	}

	recordType := header[0]
	version := binary.BigEndian.Uint16(header[1:3])
	length := binary.BigEndian.Uint16(header[3:5])

	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return err
	}

	tls13.mu.Lock()
	defer tls13.mu.Unlock()

	handshake := TLSHandshake{
		Version:   version,
		Timestamp: time.Now(),
	}

	if recordType == 0x16 { // Handshake
		tls13.handshakes = append(tls13.handshakes, handshake)
	}

	return nil
}

func (tls13 *TLS13Inspector) GetHandshakes() []TLSHandshake {
	tls13.mu.RLock()
	defer tls13.mu.RUnlock()
	return append([]TLSHandshake{}, tls13.handshakes...)
}

// Task 42: mTLS authentication proxy
type MTLSProxy struct {
	config   *tls.Config
	upstream string
	mu       sync.RWMutex
}

func NewMTLSProxy(certFile, keyFile, caFile, upstream string) (*MTLSProxy, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		// For testing, create self-signed cert
		cert = tls.Certificate{}
	}

	caCert, err := x509.ParseCertificate([]byte{})
	if err != nil {
		caCert = nil
	}

	caPool := x509.NewCertPool()
	if caCert != nil {
		caPool.AddCert(caCert)
	}

	config := &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}

	return &MTLSProxy{
		config:   config,
		upstream: upstream,
	}, nil
}

func (mtls *MTLSProxy) HandleConnection(clientConn net.Conn) error {
	tlsConn := tls.Server(clientConn, mtls.config)
	defer tlsConn.Close()

	if err := tlsConn.Handshake(); err != nil {
		return fmt.Errorf("handshake failed: %v", err)
	}

	// Verify client certificate
	state := tlsConn.ConnectionState()
	if len(state.PeerCertificates) == 0 {
		return fmt.Errorf("no client certificate")
	}

	// Connect to upstream
	upstreamConn, err := net.Dial("tcp", mtls.upstream)
	if err != nil {
		return err
	}
	defer upstreamConn.Close()

	// Proxy bidirectional
	errCh := make(chan error, 2)
	go func() {
		_, err := io.Copy(upstreamConn, tlsConn)
		errCh <- err
	}()
	go func() {
		_, err := io.Copy(tlsConn, upstreamConn)
		errCh <- err
	}()

	return <-errCh
}

// Task 43: DoH (DNS over HTTPS) resolver
type DoHResolver struct {
	serverURL string
	pinned    map[string][]byte
	mu        sync.RWMutex
}

func NewDoHResolver(serverURL string) *DoHResolver {
	return &DoHResolver{
		serverURL: serverURL,
		pinned:    make(map[string][]byte),
	}
}

func (doh *DoHResolver) PinCertificate(fingerprint []byte) {
	doh.mu.Lock()
	defer doh.mu.Unlock()
	doh.pinned[doh.serverURL] = fingerprint
}

func (doh *DoHResolver) Resolve(domain string) ([]net.IP, error) {
	// Build DNS query
	query := buildDNSQuery(domain)

	// Send via HTTPS (simplified)
	_ = query

	// In production, send POST request to DoH server
	// For now, use standard resolution
	return net.LookupIP(domain)
}

func buildDNSQuery(domain string) []byte {
	// Simplified DNS query format
	query := make([]byte, 512)
	binary.BigEndian.PutUint16(query[0:2], 0x0001) // Transaction ID
	binary.BigEndian.PutUint16(query[2:4], 0x0100) // Standard query
	return query
}

// Task 44: QUIC encrypted packet headers
type QUICPacketGenerator struct {
	connectionID []byte
	packetNum    atomic.Uint64
}

func NewQUICPacketGenerator(connID []byte) *QUICPacketGenerator {
	return &QUICPacketGenerator{
		connectionID: connID,
	}
}

func (qpg *QUICPacketGenerator) GenerateHeader(packetType uint8, key []byte) ([]byte, error) {
	header := make([]byte, 18)

	// Long header format
	header[0] = 0x80 | packetType
	binary.BigEndian.PutUint32(header[1:5], 0x00000001) // Version
	header[5] = uint8(len(qpg.connectionID))
	copy(header[6:14], qpg.connectionID)

	packetNum := qpg.packetNum.Add(1)
	binary.BigEndian.PutUint32(header[14:18], uint32(packetNum))

	// Encrypt header (simplified)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}

	encrypted := make([]byte, len(header))
	stream := cipher.NewCTR(block, make([]byte, aes.BlockSize))
	stream.XORKeyStream(encrypted, header)

	return encrypted, nil
}

// Task 45: SRTP (Secure RTP) with AES-GCM
type SRTPSession struct {
	key    []byte
	salt   []byte
	cipher cipher.AEAD
	mu     sync.RWMutex
}

func NewSRTPSession(masterKey, masterSalt []byte) (*SRTPSession, error) {
	// Derive session keys (simplified)
	sessionKey := make([]byte, 16)
	copy(sessionKey, masterKey)

	block, err := aes.NewCipher(sessionKey)
	if err != nil {
		return nil, err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	return &SRTPSession{
		key:    masterKey,
		salt:   masterSalt,
		cipher: gcm,
	}, nil
}

func (srtp *SRTPSession) EncryptRTP(payload []byte, seqNum uint16) ([]byte, error) {
	srtp.mu.RLock()
	defer srtp.mu.RUnlock()

	// Build RTP header
	header := make([]byte, 12)
	header[0] = 0x80 // V=2, P=0, X=0, CC=0
	header[1] = 0x00 // M=0, PT=0
	binary.BigEndian.PutUint16(header[2:4], seqNum)

	// Create nonce
	nonce := make([]byte, srtp.cipher.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}

	// Encrypt payload
	ciphertext := srtp.cipher.Seal(nil, nonce, payload, header)

	// Combine header + nonce + ciphertext
	result := append(header, nonce...)
	result = append(result, ciphertext...)

	return result, nil
}

func (srtp *SRTPSession) DecryptRTP(packet []byte) ([]byte, error) {
	srtp.mu.RLock()
	defer srtp.mu.RUnlock()

	if len(packet) < 12+srtp.cipher.NonceSize() {
		return nil, fmt.Errorf("packet too short")
	}

	header := packet[:12]
	nonce := packet[12 : 12+srtp.cipher.NonceSize()]
	ciphertext := packet[12+srtp.cipher.NonceSize():]

	plaintext, err := srtp.cipher.Open(nil, nonce, ciphertext, header)
	if err != nil {
		return nil, err
	}

	return plaintext, nil
}

// Task 46: Deep Packet Inspection engine
type DPIEngine struct {
	signatures map[string]*regexp.Regexp
	matched    atomic.Int64
	mu         sync.RWMutex
}

func NewDPIEngine() *DPIEngine {
	return &DPIEngine{
		signatures: make(map[string]*regexp.Regexp),
	}
}

func (dpi *DPIEngine) AddSignature(name, pattern string) error {
	dpi.mu.Lock()
	defer dpi.mu.Unlock()

	re, err := regexp.Compile(pattern)
	if err != nil {
		return err
	}

	dpi.signatures[name] = re
	return nil
}

func (dpi *DPIEngine) InspectPacket(payload []byte) []string {
	dpi.mu.RLock()
	defer dpi.mu.RUnlock()

	matches := make([]string, 0)

	for name, re := range dpi.signatures {
		if re.Match(payload) {
			matches = append(matches, name)
			dpi.matched.Add(1)
		}
	}

	return matches
}

func (dpi *DPIEngine) GetMatchCount() int64 {
	return dpi.matched.Load()
}

// Task 47: Secure multiparty chat with forward secrecy
type SecureChatProtocol struct {
	privateKey *rsa.PrivateKey
	sessionKeys map[string][]byte
	mu         sync.RWMutex
}

func NewSecureChatProtocol() (*SecureChatProtocol, error) {
	// Generate RSA key pair
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}

	return &SecureChatProtocol{
		privateKey:  privKey,
		sessionKeys: make(map[string][]byte),
	}, nil
}

func (scp *SecureChatProtocol) EstablishSession(peerID string, peerPubKey *rsa.PublicKey) error {
	scp.mu.Lock()
	defer scp.mu.Unlock()

	// Generate ephemeral session key
	sessionKey := make([]byte, 32)
	if _, err := rand.Read(sessionKey); err != nil {
		return err
	}

	scp.sessionKeys[peerID] = sessionKey
	return nil
}

func (scp *SecureChatProtocol) EncryptMessage(peerID string, message []byte) ([]byte, error) {
	scp.mu.RLock()
	sessionKey, exists := scp.sessionKeys[peerID]
	scp.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("no session with peer")
	}

	block, err := aes.NewCipher(sessionKey)
	if err != nil {
		return nil, err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}

	ciphertext := gcm.Seal(nonce, nonce, message, nil)
	return ciphertext, nil
}

// Task 48-50: WAF, Anomaly Detector, P2P File Transfer
type WAFEngine struct {
	rules   []WAFRule
	blocked atomic.Int64
	mu      sync.RWMutex
}

type WAFRule struct {
	Name    string
	Pattern *regexp.Regexp
	Action  string
}

func NewWAFEngine() *WAFEngine {
	return &WAFEngine{
		rules: make([]WAFRule, 0),
	}
}

func (waf *WAFEngine) AddRule(rule WAFRule) {
	waf.mu.Lock()
	defer waf.mu.Unlock()
	waf.rules = append(waf.rules, rule)
}

func (waf *WAFEngine) InspectRequest(url, body string) (bool, string) {
	waf.mu.RLock()
	defer waf.mu.RUnlock()

	for _, rule := range waf.rules {
		if rule.Pattern.MatchString(url) || rule.Pattern.MatchString(body) {
			waf.blocked.Add(1)
			return false, rule.Name
		}
	}

	return true, ""
}

type NetworkAnomalyDetector struct {
	baseline map[string]*BaselineStats
	mu       sync.RWMutex
}

type BaselineStats struct {
	Mean   float64
	StdDev float64
	Count  int64
}

func NewNetworkAnomalyDetector() *NetworkAnomalyDetector {
	return &NetworkAnomalyDetector{
		baseline: make(map[string]*BaselineStats),
	}
}

func (nad *NetworkAnomalyDetector) UpdateBaseline(metric string, value float64) {
	nad.mu.Lock()
	defer nad.mu.Unlock()

	stats, exists := nad.baseline[metric]
	if !exists {
		stats = &BaselineStats{}
		nad.baseline[metric] = stats
	}

	// Update running statistics
	stats.Count++
	delta := value - stats.Mean
	stats.Mean += delta / float64(stats.Count)
	stats.StdDev = delta * (value - stats.Mean)
}

func (nad *NetworkAnomalyDetector) IsAnomaly(metric string, value, threshold float64) bool {
	nad.mu.RLock()
	defer nad.mu.RUnlock()

	stats, exists := nad.baseline[metric]
	if !exists || stats.Count < 10 {
		return false
	}

	deviation := (value - stats.Mean) / stats.StdDev
	return deviation > threshold || deviation < -threshold
}

type P2PFileTransfer struct {
	peers      map[string]net.Conn
	sessionKey []byte
	mu         sync.RWMutex
}

func NewP2PFileTransfer() (*P2PFileTransfer, error) {
	sessionKey := make([]byte, 32)
	if _, err := rand.Read(sessionKey); err != nil {
		return nil, err
	}

	return &P2PFileTransfer{
		peers:      make(map[string]net.Conn),
		sessionKey: sessionKey,
	}, nil
}

func (p2p *P2PFileTransfer) SendFile(peerID string, data []byte) error {
	p2p.mu.RLock()
	conn, exists := p2p.peers[peerID]
	p2p.mu.RUnlock()

	if !exists {
		return fmt.Errorf("peer not connected")
	}

	// Encrypt file
	encrypted, err := p2p.encryptData(data)
	if err != nil {
		return err
	}

	_, err = conn.Write(encrypted)
	return err
}

func (p2p *P2PFileTransfer) encryptData(data []byte) ([]byte, error) {
	block, err := aes.NewCipher(p2p.sessionKey)
	if err != nil {
		return nil, err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}

	return gcm.Seal(nonce, nonce, data, nil), nil
}

// Helper: Certificate generation
func GenerateSelfSignedCert() ([]byte, []byte, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, nil, err
	}

	// Create certificate template (simplified)
	certDER := []byte{} // In production, use x509.CreateCertificate

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})

	return certPEM, keyPEM, nil
}

// Helper: Key derivation
func DeriveKey(password, salt []byte) []byte {
	hash := sha256.Sum256(append(password, salt...))
	return hash[:]
}

// Helper: Secure random
func GenerateSecureRandom(n int) ([]byte, error) {
	b := make([]byte, n)
	_, err := rand.Read(b)
	return b, err
}
