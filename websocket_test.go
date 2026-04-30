// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestComputeAcceptKey(t *testing.T) {
	challengeKey := "dGhlIHNhbXBsZSBub25jZQ=="
	expectedAcceptKey := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="

	result := computeAcceptKey(challengeKey)
	assert.Equal(t, expectedAcceptKey, result)
}

func TestTokenListContainsValueStr(t *testing.T) {
	tests := []struct {
		name     string
		header   string
		value    string
		expected bool
	}{
		{
			name:     "single match",
			header:   "websocket",
			value:    "websocket",
			expected: true,
		},
		{
			name:     "case insensitive",
			header:   "WebSocket",
			value:    "websocket",
			expected: true,
		},
		{
			name:     "multiple values with match",
			header:   "keep-alive, upgrade",
			value:    "upgrade",
			expected: true,
		},
		{
			name:     "no match",
			header:   "keep-alive",
			value:    "upgrade",
			expected: false,
		},
		{
			name:     "with whitespace",
			header:   "  websocket  ",
			value:    "websocket",
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := tokenListContainsValueStr(tt.header, tt.value)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestWebSocketMessageType_IsControl(t *testing.T) {
	tests := []struct {
		name     string
		opcode   WebSocketMessageType
		expected bool
	}{
		{
			name:     "continuation frame",
			opcode:   WebSocketContinuationFrame,
			expected: false,
		},
		{
			name:     "text message",
			opcode:   WebSocketTextMessage,
			expected: false,
		},
		{
			name:     "binary message",
			opcode:   WebSocketBinaryMessage,
			expected: false,
		},
		{
			name:     "close message",
			opcode:   WebSocketCloseMessage,
			expected: true,
		},
		{
			name:     "ping message",
			opcode:   WebSocketPingMessage,
			expected: true,
		},
		{
			name:     "pong message",
			opcode:   WebSocketPongMessage,
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.opcode.IsControl())
		})
	}
}

func TestWebSocketMessageType_IsData(t *testing.T) {
	tests := []struct {
		name     string
		opcode   WebSocketMessageType
		expected bool
	}{
		{
			name:     "continuation frame",
			opcode:   WebSocketContinuationFrame,
			expected: true,
		},
		{
			name:     "text message",
			opcode:   WebSocketTextMessage,
			expected: true,
		},
		{
			name:     "binary message",
			opcode:   WebSocketBinaryMessage,
			expected: true,
		},
		{
			name:     "close message",
			opcode:   WebSocketCloseMessage,
			expected: false,
		},
		{
			name:     "ping message",
			opcode:   WebSocketPingMessage,
			expected: false,
		},
		{
			name:     "pong message",
			opcode:   WebSocketPongMessage,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.opcode.IsData())
		})
	}
}

func TestDefaultWebSocketUpgrader(t *testing.T) {
	assert.NotNil(t, DefaultWebSocketUpgrader)
	assert.Equal(t, 4096, DefaultWebSocketUpgrader.ReadBufferSize)
	assert.Equal(t, 4096, DefaultWebSocketUpgrader.WriteBufferSize)
}

func TestWebSocketMessageTypeConstants(t *testing.T) {
	assert.Equal(t, WebSocketMessageType(0), WebSocketContinuationFrame)
	assert.Equal(t, WebSocketMessageType(1), WebSocketTextMessage)
	assert.Equal(t, WebSocketMessageType(2), WebSocketBinaryMessage)
	assert.Equal(t, WebSocketMessageType(8), WebSocketCloseMessage)
	assert.Equal(t, WebSocketMessageType(9), WebSocketPingMessage)
	assert.Equal(t, WebSocketMessageType(10), WebSocketPongMessage)
}

func TestWebSocketErrorConstants(t *testing.T) {
	assert.NotNil(t, ErrWebSocketUpgradeFailed)
	assert.Equal(t, "websocket upgrade failed", ErrWebSocketUpgradeFailed.Error())

	assert.NotNil(t, ErrWebSocketClosed)
	assert.Equal(t, "websocket connection closed", ErrWebSocketClosed.Error())

	assert.NotNil(t, ErrWebSocketProtocolViolation)
	assert.Equal(t, "websocket protocol violation", ErrWebSocketProtocolViolation.Error())

	assert.NotNil(t, ErrWebSocketMessageTooLarge)
	assert.Equal(t, "websocket message too large", ErrWebSocketMessageTooLarge.Error())
}

func TestWebSocketCloseCodeConstants(t *testing.T) {
	assert.Equal(t, WebSocketCloseCode(1000), CloseNormalClosure)
	assert.Equal(t, WebSocketCloseCode(1001), CloseGoingAway)
	assert.Equal(t, WebSocketCloseCode(1002), CloseProtocolError)
	assert.Equal(t, WebSocketCloseCode(1003), CloseUnsupportedData)
	assert.Equal(t, WebSocketCloseCode(1005), CloseNoStatusReceived)
	assert.Equal(t, WebSocketCloseCode(1006), CloseAbnormalClosure)
	assert.Equal(t, WebSocketCloseCode(1007), CloseInvalidFramePayload)
	assert.Equal(t, WebSocketCloseCode(1008), ClosePolicyViolation)
	assert.Equal(t, WebSocketCloseCode(1009), CloseMessageTooBig)
	assert.Equal(t, WebSocketCloseCode(1010), CloseMandatoryExtension)
	assert.Equal(t, WebSocketCloseCode(1011), CloseInternalServerErr)
	assert.Equal(t, WebSocketCloseCode(1012), CloseServiceRestart)
	assert.Equal(t, WebSocketCloseCode(1013), CloseTryAgainLater)
	assert.Equal(t, WebSocketCloseCode(1015), CloseTLSHandshake)
}

func TestWebSocketIsWebSocket(t *testing.T) {
	e := New()

	tests := []struct {
		name     string
		headers  map[string]string
		expected bool
	}{
		{
			name: "valid websocket headers",
			headers: map[string]string{
				HeaderUpgrade:    "websocket",
				HeaderConnection: "upgrade",
			},
			expected: true,
		},
		{
			name: "valid websocket headers case insensitive",
			headers: map[string]string{
				HeaderUpgrade:    "WebSocket",
				HeaderConnection: "Upgrade",
			},
			expected: true,
		},
		{
			name: "no upgrade header",
			headers: map[string]string{
				HeaderConnection: "upgrade",
			},
			expected: false,
		},
		{
			name: "no connection header",
			headers: map[string]string{
				HeaderUpgrade: "websocket",
			},
			expected: false,
		},
		{
			name: "wrong upgrade value",
			headers: map[string]string{
				HeaderUpgrade:    "h2c",
				HeaderConnection: "upgrade",
			},
			expected: false,
		},
		{
			name:     "no headers",
			headers:  map[string]string{},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			assert.Equal(t, tt.expected, c.IsWebSocket())
		})
	}
}

func buildWebSocketFrame(fin bool, opcode WebSocketMessageType, mask bool, payload []byte, maskKey [4]byte) []byte {
	var buf bytes.Buffer

	firstByte := byte(0)
	if fin {
		firstByte |= 0x80
	}
	firstByte |= byte(opcode)
	buf.WriteByte(firstByte)

	secondByte := byte(0)
	if mask {
		secondByte |= 0x80
	}

	length := len(payload)
	switch {
	case length <= 125:
		secondByte |= byte(length)
		buf.WriteByte(secondByte)
	case length <= 65535:
		secondByte |= 126
		buf.WriteByte(secondByte)
		lenBuf := make([]byte, 2)
		binary.BigEndian.PutUint16(lenBuf, uint16(length))
		buf.Write(lenBuf)
	default:
		secondByte |= 127
		buf.WriteByte(secondByte)
		lenBuf := make([]byte, 8)
		binary.BigEndian.PutUint64(lenBuf, uint64(length))
		buf.Write(lenBuf)
	}

	if mask {
		buf.Write(maskKey[:])
		maskedPayload := make([]byte, length)
		for i := range payload {
			maskedPayload[i] = payload[i] ^ maskKey[i%4]
		}
		buf.Write(maskedPayload)
	} else {
		buf.Write(payload)
	}

	return buf.Bytes()
}

type pipeConn struct {
	readBuf  *bytes.Buffer
	writeBuf *bytes.Buffer
}

func newPipeConn() (*pipeConn, *pipeConn) {
	buf1 := &bytes.Buffer{}
	buf2 := &bytes.Buffer{}
	return &pipeConn{readBuf: buf1, writeBuf: buf2},
		&pipeConn{readBuf: buf2, writeBuf: buf1}
}

func (p *pipeConn) Read(b []byte) (n int, err error) {
	return p.readBuf.Read(b)
}

func (p *pipeConn) Write(b []byte) (n int, err error) {
	return p.writeBuf.Write(b)
}

func (p *pipeConn) Close() error { return nil }

func (p *pipeConn) LocalAddr() net.Addr  { return nil }
func (p *pipeConn) RemoteAddr() net.Addr { return nil }

func (p *pipeConn) SetDeadline(t time.Time) error      { return nil }
func (p *pipeConn) SetReadDeadline(t time.Time) error  { return nil }
func (p *pipeConn) SetWriteDeadline(t time.Time) error { return nil }

func TestWebSocketFrameParsing(t *testing.T) {
	t.Run("single frame text message", func(t *testing.T) {
		clientConn, serverConn := newPipeConn()

		testData := []byte("Hello WebSocket!")
		maskKey := [4]byte{0x01, 0x02, 0x03, 0x04}
		frame := buildWebSocketFrame(true, WebSocketTextMessage, true, testData, maskKey)

		clientConn.writeBuf.Write(frame)

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		msgType, msg, err := wsConn.ReadMessage()
		assert.NoError(t, err)
		assert.Equal(t, WebSocketTextMessage, msgType)
		assert.Equal(t, testData, msg)
	})

	t.Run("single frame binary message", func(t *testing.T) {
		clientConn, serverConn := newPipeConn()

		testData := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
		maskKey := [4]byte{0x10, 0x20, 0x30, 0x40}
		frame := buildWebSocketFrame(true, WebSocketBinaryMessage, true, testData, maskKey)

		clientConn.writeBuf.Write(frame)

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		msgType, msg, err := wsConn.ReadMessage()
		assert.NoError(t, err)
		assert.Equal(t, WebSocketBinaryMessage, msgType)
		assert.Equal(t, testData, msg)
	})

	t.Run("fragmented message", func(t *testing.T) {
		clientConn, serverConn := newPipeConn()

		part1 := []byte("Hello ")
		part2 := []byte("Fragmented ")
		part3 := []byte("WebSocket!")

		maskKey1 := [4]byte{0x01, 0x02, 0x03, 0x04}
		maskKey2 := [4]byte{0x05, 0x06, 0x07, 0x08}
		maskKey3 := [4]byte{0x09, 0x0A, 0x0B, 0x0C}

		frame1 := buildWebSocketFrame(false, WebSocketTextMessage, true, part1, maskKey1)
		frame2 := buildWebSocketFrame(false, WebSocketContinuationFrame, true, part2, maskKey2)
		frame3 := buildWebSocketFrame(true, WebSocketContinuationFrame, true, part3, maskKey3)

		clientConn.writeBuf.Write(frame1)
		clientConn.writeBuf.Write(frame2)
		clientConn.writeBuf.Write(frame3)

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		msgType, msg, err := wsConn.ReadMessage()
		assert.NoError(t, err)
		assert.Equal(t, WebSocketTextMessage, msgType)
		assert.Equal(t, append(append(part1, part2...), part3...), msg)
	})

	t.Run("extended length (126)", func(t *testing.T) {
		clientConn, serverConn := newPipeConn()

		testData := make([]byte, 300)
		for i := range testData {
			testData[i] = byte(i % 256)
		}

		maskKey := [4]byte{0x01, 0x02, 0x03, 0x04}
		frame := buildWebSocketFrame(true, WebSocketBinaryMessage, true, testData, maskKey)

		clientConn.writeBuf.Write(frame)

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		msgType, msg, err := wsConn.ReadMessage()
		assert.NoError(t, err)
		assert.Equal(t, WebSocketBinaryMessage, msgType)
		assert.Equal(t, testData, msg)
	})

	t.Run("empty frame", func(t *testing.T) {
		clientConn, serverConn := newPipeConn()

		maskKey := [4]byte{0x01, 0x02, 0x03, 0x04}
		frame := buildWebSocketFrame(true, WebSocketTextMessage, true, []byte{}, maskKey)

		clientConn.writeBuf.Write(frame)

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		msgType, msg, err := wsConn.ReadMessage()
		assert.NoError(t, err)
		assert.Equal(t, WebSocketTextMessage, msgType)
		assert.Empty(t, msg)
	})

	t.Run("pong response to ping", func(t *testing.T) {
		clientConn, serverConn := newPipeConn()

		pingData := []byte("ping")
		maskKey := [4]byte{0x01, 0x02, 0x03, 0x04}
		pingFrame := buildWebSocketFrame(true, WebSocketPingMessage, true, pingData, maskKey)

		textData := []byte("Hello after ping")
		maskKey2 := [4]byte{0x05, 0x06, 0x07, 0x08}
		textFrame := buildWebSocketFrame(true, WebSocketTextMessage, true, textData, maskKey2)

		clientConn.writeBuf.Write(pingFrame)
		clientConn.writeBuf.Write(textFrame)

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		msgType, msg, err := wsConn.ReadMessage()
		assert.NoError(t, err)
		assert.Equal(t, WebSocketTextMessage, msgType)
		assert.Equal(t, textData, msg)
	})
}

func TestWriteMessage(t *testing.T) {
	t.Run("write text message", func(t *testing.T) {
		serverConn, clientConn := newPipeConn()

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		testData := []byte("Hello from server!")
		err := wsConn.WriteMessage(WebSocketTextMessage, testData)
		assert.NoError(t, err)

		expectedFrame := buildWebSocketFrame(true, WebSocketTextMessage, false, testData, [4]byte{})
		assert.Equal(t, expectedFrame, clientConn.readBuf.Bytes())
	})

	t.Run("write binary message", func(t *testing.T) {
		serverConn, clientConn := newPipeConn()

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		testData := []byte{0x01, 0x02, 0x03}
		err := wsConn.WriteMessage(WebSocketBinaryMessage, testData)
		assert.NoError(t, err)

		expectedFrame := buildWebSocketFrame(true, WebSocketBinaryMessage, false, testData, [4]byte{})
		assert.Equal(t, expectedFrame, clientConn.readBuf.Bytes())
	})

	t.Run("write empty message", func(t *testing.T) {
		serverConn, clientConn := newPipeConn()

		wsConn := newWebSocketConn(
			serverConn,
			bufio.NewReader(serverConn),
			bufio.NewWriter(serverConn),
		)

		err := wsConn.WriteMessage(WebSocketTextMessage, []byte{})
		assert.NoError(t, err)

		expectedFrame := buildWebSocketFrame(true, WebSocketTextMessage, false, []byte{}, [4]byte{})
		assert.Equal(t, expectedFrame, clientConn.readBuf.Bytes())
	})
}

func TestIsValidCloseCode(t *testing.T) {
	tests := []struct {
		name     string
		code     WebSocketCloseCode
		expected bool
	}{
		{
			name:     "normal closure",
			code:     CloseNormalClosure,
			expected: true,
		},
		{
			name:     "protocol error",
			code:     CloseProtocolError,
			expected: true,
		},
		{
			name:     "user defined code 3000",
			code:     3000,
			expected: true,
		},
		{
			name:     "user defined code 4000",
			code:     4000,
			expected: true,
		},
		{
			name:     "user defined code 4999",
			code:     4999,
			expected: true,
		},
		{
			name:     "invalid code 0",
			code:     0,
			expected: false,
		},
		{
			name:     "invalid code 1",
			code:     1,
			expected: false,
		},
		{
			name:     "invalid code 999",
			code:     999,
			expected: false,
		},
		{
			name:     "invalid code 5000",
			code:     5000,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := &wsConn{}
			assert.Equal(t, tt.expected, conn.isValidCloseCode(tt.code))
		})
	}
}

func TestIsValidClosePayload(t *testing.T) {
	tests := []struct {
		name     string
		code     WebSocketCloseCode
		payload  []byte
		expected bool
	}{
		{
			name:     "empty payload",
			code:     CloseNormalClosure,
			payload:  []byte{},
			expected: true,
		},
		{
			name:     "valid payload with code and reason",
			code:     CloseNormalClosure,
			payload:  []byte{0x03, 0xE8, 'H', 'e', 'l', 'l', 'o'},
			expected: true,
		},
		{
			name:     "only 1 byte (invalid)",
			code:     CloseNormalClosure,
			payload:  []byte{0x01},
			expected: false,
		},
		{
			name:     "payload too large",
			code:     CloseNormalClosure,
			payload:  make([]byte, 200),
			expected: false,
		},
		{
			name:     "max valid payload size",
			code:     CloseNormalClosure,
			payload:  make([]byte, 125),
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := &wsConn{}
			assert.Equal(t, tt.expected, conn.isValidClosePayload(tt.code, tt.payload))
		})
	}
}

func TestSetReadLimit(t *testing.T) {
	conn := &wsConn{
		readLimit: 1024,
	}

	assert.Equal(t, int64(1024), conn.readLimit)

	conn.SetReadLimit(4096)
	assert.Equal(t, int64(4096), conn.readLimit)
}
