package rpc

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"p2p-overlay/internal/nodeid"
	"p2p-overlay/internal/protocol"
)

type conn struct {
	sentBytes    *atomic.Uint64
	netConn      net.Conn
	dec          *protocol.StreamDecoder
	remote       nodeid.ID
	writeMu      sync.Mutex
	writeTimeout time.Duration
	sessionID    []byte
	sendSeq      uint64
	recvSeq      uint64
}

const (
	sessionIDSize   = 16
	SessionOverhead = sessionIDSize + 8
	sessionExporter = "EXPORTER-p2p-overlay-session-v1"
)

func newConn(nc *tls.Conn, writeTimeout time.Duration) (*conn, error) {
	if writeTimeout <= 0 {
		writeTimeout = 10 * time.Second
	}
	state := nc.ConnectionState()
	if state.NegotiatedProtocol != applicationProtocol {
		return nil, errors.New("RPC session protocol was not negotiated")
	}
	id, err := state.ExportKeyingMaterial(sessionExporter, nil, sessionIDSize)
	if err != nil {
		return nil, err
	}
	return &conn{
		netConn:      nc,
		dec:          protocol.NewStreamDecoder(nc),
		writeTimeout: writeTimeout,
		sessionID:    id,
	}, nil
}

func (c *conn) write(f *protocol.Frame) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if len(f.Payload)+SessionOverhead > int(c.dec.MaxPayload) {
		return errors.New("configured payload limit exceeded")
	}
	wire := *f
	c.sendSeq++
	wire.Payload = make([]byte, SessionOverhead+len(f.Payload))
	copy(wire.Payload, c.sessionID)
	binary.BigEndian.PutUint64(wire.Payload[sessionIDSize:SessionOverhead], c.sendSeq)
	copy(wire.Payload[SessionOverhead:], f.Payload)
	_ = c.netConn.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	err := wire.Encode(c.netConn)
	if err != nil {
		c.close()
		return err
	}
	if c.sentBytes != nil {
		c.sentBytes.Add(uint64(protocol.FrameHeaderSize + len(wire.Payload)))
	}
	return nil
}

func (c *conn) read(timeout time.Duration) (*protocol.Frame, error) {
	_ = c.netConn.SetReadDeadline(time.Now().Add(timeout))
	f, err := c.dec.ReadFrame()
	if err != nil {
		return nil, err
	}
	if err := c.unwrap(f); err != nil {
		return nil, err
	}
	return f, nil
}

func (c *conn) unwrap(f *protocol.Frame) error {
	if len(f.Payload) < SessionOverhead || !bytes.Equal(f.Payload[:sessionIDSize], c.sessionID) {
		return errors.New("invalid RPC session")
	}
	seq := binary.BigEndian.Uint64(f.Payload[sessionIDSize:SessionOverhead])
	if seq == 0 || seq != c.recvSeq+1 {
		return errors.New("invalid RPC sequence")
	}
	c.recvSeq = seq
	f.Payload = f.Payload[SessionOverhead:]
	f.PayloadLength = uint32(len(f.Payload))
	return nil
}

func (c *conn) close() { _ = c.netConn.Close() }
