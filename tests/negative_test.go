package tests

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"p2p-overlay/internal/protocol"
)

func TestPayloadTooLarge(t *testing.T) {
	var buf bytes.Buffer
	header := make([]byte, protocol.FrameHeaderSize)
	header[0] = 1
	header[1] = byte(protocol.FramePing)
	header[20] = 0xFF
	header[21] = 0xFF
	header[22] = 0xFF
	header[23] = 0xFF
	buf.Write(header)

	_, err := protocol.DecodeFrameHeader(buf.Bytes())
	if err == nil {
		t.Fatal("expected error for oversized payload")
	}
}

func TestPartialHeader(t *testing.T) {
	header := make([]byte, 10)
	_, err := protocol.DecodeFrameHeader(header)
	if err == nil {
		t.Fatal("expected error for partial header")
	}
}

func TestPartialPayload(t *testing.T) {
	var wire bytes.Buffer
	if err := (&protocol.Frame{Version: 1, Type: protocol.FramePing, Payload: []byte("body")}).Encode(&wire); err != nil {
		t.Fatal(err)
	}
	wire.Truncate(wire.Len() - 1)
	if _, err := protocol.NewStreamDecoder(&wire).ReadFrame(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected truncated payload, got %v", err)
	}
}

func TestConfiguredPayloadLimitBeforeRead(t *testing.T) {
	header := make([]byte, protocol.FrameHeaderSize)
	header[0] = 1
	header[1] = byte(protocol.FramePing)
	header[23] = 9
	decoder := protocol.NewStreamDecoder(bytes.NewReader(header))
	decoder.MaxPayload = 8
	if _, err := decoder.ReadFrame(); err == nil || !strings.Contains(err.Error(), "configured payload limit") {
		t.Fatalf("length not rejected before payload read: %v", err)
	}
}
