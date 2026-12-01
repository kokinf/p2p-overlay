package rpc

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"net"
	"p2p-overlay/internal/identity"
	"p2p-overlay/internal/nodeid"
	"p2p-overlay/internal/protocol"
	"p2p-overlay/internal/protocol/serialization"
	"sync/atomic"
	"testing"
	"time"
)

type damagedTLSWriter struct {
	net.Conn
	damage bool
}

func (c *damagedTLSWriter) Write(data []byte) (int, error) {
	if c.damage && len(data) > 5 {
		c.damage = false
		data = append([]byte(nil), data...)
		data[len(data)-1] ^= 1
	}
	return c.Conn.Write(data)
}

func TestTLSRejectsDamagedRecordBeforeRPC(t *testing.T) {
	clientID, serverID := trustManager(t, nil), trustManager(t, nil)
	clientWire, serverWire := net.Pipe()
	defer clientWire.Close()
	defer serverWire.Close()
	transport := &damagedTLSWriter{Conn: clientWire}
	client := tls.Client(transport, &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{clientID.tlsCert},
		InsecureSkipVerify: true,
	})
	server := tls.Server(serverWire, &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverID.tlsCert},
		ClientAuth: tls.RequireAnyClientCert, SessionTicketsDisabled: true,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	serverHandshake := make(chan error, 1)
	go func() { serverHandshake <- server.HandshakeContext(ctx) }()
	if err := client.HandshakeContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-serverHandshake; err != nil {
		t.Fatal(err)
	}
	transport.damage = true
	_ = clientWire.SetDeadline(time.Now().Add(time.Second))
	_ = serverWire.SetDeadline(time.Now().Add(time.Second))
	writeDone := make(chan error, 1)
	go func() { writeDone <- (&protocol.Frame{Type: protocol.FramePing}).Encode(client) }()
	if frame, err := protocol.NewStreamDecoder(server).ReadFrame(); err == nil || frame != nil {
		t.Fatalf("damaged TLS produced an RPC frame: %v, %v", frame, err)
	}
	_ = clientWire.Close()
	<-writeDone
}

func TestTruncatedPayloadLeavesNodeAvailable(t *testing.T) {
	var calls atomic.Int32
	server := trustManager(t, func(context.Context, nodeid.ID, *protocol.Frame) (*protocol.Frame, error) {
		calls.Add(1)
		return &protocol.Frame{Type: protocol.FramePong}, nil
	})
	address := serveTrust(t, server)
	client := trustManager(t, nil)
	socket, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", address, &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{client.tlsCert},
		NextProtos: []string{applicationProtocol}, InsecureSkipVerify: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	var wire bytes.Buffer
	if err := (&protocol.Frame{Version: 1, Type: protocol.FramePing, Payload: make([]byte, SessionOverhead+1)}).Encode(&wire); err != nil {
		t.Fatal(err)
	}
	if _, err := socket.Write(wire.Bytes()[:wire.Len()-1]); err != nil {
		t.Fatal(err)
	}
	if err := socket.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Call(context.Background(), server.ID(), address, &protocol.Frame{Type: protocol.FramePing}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("unexpected number of handled requests: %d", calls.Load())
	}
}

func TestSessionEnvelopeRejectsDuplicateAndOtherSession(t *testing.T) {
	first := &conn{sessionID: []byte("first-connection")}
	second := &conn{sessionID: []byte("other-connection")}
	payload := make([]byte, SessionOverhead)
	copy(payload, first.sessionID)
	binary.BigEndian.PutUint64(payload[sessionIDSize:], 1)
	for _, step := range []struct {
		connection *conn
		wantError  bool
	}{{first, false}, {first, true}, {second, true}} {
		f := &protocol.Frame{Payload: payload}
		if err := step.connection.unwrap(f); (err != nil) != step.wantError {
			t.Fatalf("unexpected session validation result: %v", err)
		}
	}
}

func trustManager(t *testing.T, h Handler) *Manager {
	t.Helper()
	id, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager(id, serialization.MsgPackCodec{}, h, time.Second)
	t.Cleanup(m.Close)
	return m
}
func serveTrust(t *testing.T, m *Manager) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); ln.Close() })
	go m.Serve(ctx, ln)
	return ln.Addr().String()
}
func TestResponseTypeBoundToRequest(t *testing.T) {
	server := trustManager(t, func(context.Context, nodeid.ID, *protocol.Frame) (*protocol.Frame, error) {
		return &protocol.Frame{Type: protocol.FrameFindNodeResponse}, nil
	})
	address := serveTrust(t, server)
	client := trustManager(t, nil)
	if _, err := client.Call(context.Background(), server.ID(), address, &protocol.Frame{Type: protocol.FramePing}); err == nil {
		t.Fatal("wrong response type accepted")
	}
}
func TestAdmissionAllowlist(t *testing.T) {
	var handled atomic.Int32
	server := trustManager(t, func(context.Context, nodeid.ID, *protocol.Frame) (*protocol.Frame, error) {
		handled.Add(1)
		return &protocol.Frame{Type: protocol.FramePong}, nil
	})
	allowed := trustManager(t, nil)
	server.SetAdmissionAllowlist([]nodeid.ID{allowed.ID()})
	address := serveTrust(t, server)
	if _, err := allowed.Call(context.Background(), server.ID(), address, &protocol.Frame{Type: protocol.FramePing}); err != nil {
		t.Fatal(err)
	}
	for range 8 {
		denied := trustManager(t, nil)
		if _, err := denied.Call(context.Background(), server.ID(), address, &protocol.Frame{Type: protocol.FramePing}); err == nil {
			t.Fatal("unlisted identity admitted")
		}
	}
	if handled.Load() != 1 {
		t.Fatal("denied peer caused an application action")
	}
	t.Log("admitted identity: 1/1; fresh unenrolled identities: 0/8; application actions: 1")
}
func TestReplayWindowAndManagerRestart(t *testing.T) {
	m := trustManager(t, nil)
	id := [16]byte{1}
	now := time.Now()
	if !m.reserveReplay(id, now) || m.reserveReplay(id, now.Add(replayWindow-time.Nanosecond)) {
		t.Fatal("replay accepted inside window")
	}
	if !m.reserveReplay(id, now.Add(replayWindow)) {
		t.Fatal("expired request remains reserved")
	}
	restarted := NewManager(m.id, serialization.MsgPackCodec{}, nil, time.Second)
	t.Cleanup(restarted.Close)
	if !restarted.reserveReplay(id, now) {
		t.Fatal("new process cache unexpectedly persisted")
	}
	t.Log("same authenticated plaintext request may execute again after 2 minutes or a process restart; old TLS ciphertext remains invalid in a new session")
}

func TestResponseBoundToConnection(t *testing.T) {
	m := trustManager(t, nil)
	id := [16]byte{8}
	expected := &conn{}
	other := &conn{}
	ch := make(chan *protocol.Frame, 1)
	m.pending[id] = ch
	m.pendingPeer[id] = expected
	frame := &protocol.Frame{RequestID: id, Type: protocol.FramePong}
	m.deliver(other, frame)
	if len(ch) != 0 || len(m.pending) != 1 {
		t.Fatal("foreign connection satisfied pending RPC")
	}
	m.deliver(expected, frame)
	if len(ch) != 1 || len(m.pending) != 0 {
		t.Fatal("expected response not delivered")
	}
}
