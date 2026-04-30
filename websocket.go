// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	ErrWebSocketUpgradeFailed    = errors.New("websocket upgrade failed")
	ErrWebSocketClosed           = errors.New("websocket connection closed")
	ErrWebSocketProtocolViolation = errors.New("websocket protocol violation")
	ErrWebSocketMessageTooLarge   = errors.New("websocket message too large")
)

const (
	webSocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	maxFrameSize  = math.MaxInt32
)

type WebSocketMessageType int

const (
	WebSocketContinuationFrame WebSocketMessageType = 0
	WebSocketTextMessage       WebSocketMessageType = 1
	WebSocketBinaryMessage     WebSocketMessageType = 2
	WebSocketCloseMessage      WebSocketMessageType = 8
	WebSocketPingMessage       WebSocketMessageType = 9
	WebSocketPongMessage       WebSocketMessageType = 10
)

func (mt WebSocketMessageType) IsControl() bool {
	return mt >= 8
}

func (mt WebSocketMessageType) IsData() bool {
	return mt == WebSocketTextMessage || mt == WebSocketBinaryMessage || mt == WebSocketContinuationFrame
}

type WebSocketCloseCode int

const (
	CloseNormalClosure       WebSocketCloseCode = 1000
	CloseGoingAway           WebSocketCloseCode = 1001
	CloseProtocolError       WebSocketCloseCode = 1002
	CloseUnsupportedData     WebSocketCloseCode = 1003
	CloseNoStatusReceived    WebSocketCloseCode = 1005
	CloseAbnormalClosure     WebSocketCloseCode = 1006
	CloseInvalidFramePayload WebSocketCloseCode = 1007
	ClosePolicyViolation     WebSocketCloseCode = 1008
	CloseMessageTooBig       WebSocketCloseCode = 1009
	CloseMandatoryExtension  WebSocketCloseCode = 1010
	CloseInternalServerErr   WebSocketCloseCode = 1011
	CloseServiceRestart      WebSocketCloseCode = 1012
	CloseTryAgainLater       WebSocketCloseCode = 1013
	CloseTLSHandshake        WebSocketCloseCode = 1015
)

type WebSocketConn interface {
	ReadMessage() (messageType WebSocketMessageType, p []byte, err error)
	WriteMessage(messageType WebSocketMessageType, p []byte) error
	Close() error
	CloseWithCode(code WebSocketCloseCode, reason string) error
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	RemoteAddr() net.Addr
	LocalAddr() net.Addr
	SetReadLimit(limit int64)
}

type wsConn struct {
	conn          net.Conn
	reader        *bufio.Reader
	writer        *bufio.Writer
	readDeadline  time.Time
	writeDeadline time.Time
	readLimit     int64
	readMu        sync.Mutex
	writeMu       sync.Mutex

	fragmentedMessageType WebSocketMessageType
	fragmentedBuffer      []byte
	fragmented            bool
}

func newWebSocketConn(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer) WebSocketConn {
	return &wsConn{
		conn:      conn,
		reader:    reader,
		writer:    writer,
		readLimit: math.MaxInt64,
	}
}

func (w *wsConn) RemoteAddr() net.Addr {
	return w.conn.RemoteAddr()
}

func (w *wsConn) LocalAddr() net.Addr {
	return w.conn.LocalAddr()
}

func (w *wsConn) SetReadDeadline(t time.Time) error {
	w.readDeadline = t
	return w.conn.SetReadDeadline(t)
}

func (w *wsConn) SetWriteDeadline(t time.Time) error {
	w.writeDeadline = t
	return w.conn.SetWriteDeadline(t)
}

func (w *wsConn) SetReadLimit(limit int64) {
	w.readLimit = limit
}

func (w *wsConn) ReadMessage() (WebSocketMessageType, []byte, error) {
	w.readMu.Lock()
	defer w.readMu.Unlock()

	for {
		header, err := w.readFrameHeader()
		if err != nil {
			return 0, nil, err
		}

		if header.opcode.IsControl() {
			if !header.fin {
				w.sendCloseFrame(CloseProtocolError, "control frames must not be fragmented")
				return 0, nil, ErrWebSocketProtocolViolation
			}

			if header.length > 125 {
				w.sendCloseFrame(CloseProtocolError, "control frame payload too large")
				return 0, nil, ErrWebSocketProtocolViolation
			}

			payload, err := w.readPayload(header)
			if err != nil {
				return 0, nil, err
			}

			switch header.opcode {
			case WebSocketPingMessage:
				if err := w.writePong(payload); err != nil {
					return 0, nil, err
				}
				continue

			case WebSocketPongMessage:
				continue

			case WebSocketCloseMessage:
				var code WebSocketCloseCode = CloseNoStatusReceived
				var reason string
				if len(payload) >= 2 {
					code = WebSocketCloseCode(binary.BigEndian.Uint16(payload[:2]))
					reason = string(payload[2:])
				}

				if !w.isValidCloseCode(code) {
					code = CloseProtocolError
				}

				if !w.isValidClosePayload(code, payload) {
					w.sendCloseFrame(CloseProtocolError, "invalid close payload")
					return 0, nil, ErrWebSocketProtocolViolation
				}

				w.sendCloseFrame(code, reason)
				return WebSocketCloseMessage, payload, ErrWebSocketClosed

			default:
				w.sendCloseFrame(CloseProtocolError, "unknown opcode")
				return 0, nil, ErrWebSocketProtocolViolation
			}
		}

		if header.opcode != WebSocketContinuationFrame &&
			header.opcode != WebSocketTextMessage &&
			header.opcode != WebSocketBinaryMessage {
			w.sendCloseFrame(CloseProtocolError, "unknown data opcode")
			return 0, nil, ErrWebSocketProtocolViolation
		}

		if header.rsv1 || header.rsv2 || header.rsv3 {
			w.sendCloseFrame(CloseProtocolError, "reserved bits set")
			return 0, nil, ErrWebSocketProtocolViolation
		}

		if header.opcode == WebSocketContinuationFrame {
			if !w.fragmented {
				w.sendCloseFrame(CloseProtocolError, "unexpected continuation frame")
				return 0, nil, ErrWebSocketProtocolViolation
			}
		} else {
			if w.fragmented {
				w.sendCloseFrame(CloseProtocolError, "expected continuation frame")
				return 0, nil, ErrWebSocketProtocolViolation
			}
		}

		if header.length > w.readLimit {
			w.sendCloseFrame(CloseMessageTooBig, "message too large")
			return 0, nil, ErrWebSocketMessageTooLarge
		}

		payload, err := w.readPayload(header)
		if err != nil {
			return 0, nil, err
		}

		if header.fin {
			if w.fragmented {
				w.fragmentedBuffer = append(w.fragmentedBuffer, payload...)
				msgType := w.fragmentedMessageType
				msgData := w.fragmentedBuffer

				w.fragmentedMessageType = 0
				w.fragmentedBuffer = nil
				w.fragmented = false

				return msgType, msgData, nil
			} else {
				return header.opcode, payload, nil
			}
		} else {
			if !w.fragmented {
				w.fragmentedMessageType = header.opcode
				w.fragmentedBuffer = payload
				w.fragmented = true
			} else {
				newLen := int64(len(w.fragmentedBuffer)) + int64(len(payload))
				if newLen > w.readLimit {
					w.sendCloseFrame(CloseMessageTooBig, "message too large")
					return 0, nil, ErrWebSocketMessageTooLarge
				}
				w.fragmentedBuffer = append(w.fragmentedBuffer, payload...)
			}

			continue
		}
	}
}

func (w *wsConn) WriteMessage(messageType WebSocketMessageType, p []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	if messageType != WebSocketTextMessage &&
		messageType != WebSocketBinaryMessage &&
		messageType != WebSocketCloseMessage &&
		messageType != WebSocketPingMessage &&
		messageType != WebSocketPongMessage {
		return errors.New("websocket: invalid message type")
	}

	if messageType.IsControl() && len(p) > 125 {
		return errors.New("websocket: control frame too large")
	}

	if !w.writeDeadline.IsZero() {
		if err := w.conn.SetWriteDeadline(w.writeDeadline); err != nil {
			return err
		}
		defer func() {
			_ = w.conn.SetWriteDeadline(time.Time{})
		}()
	}

	header := wsFrameHeader{
		fin:     true,
		opcode:  messageType,
		mask:    false,
		length:  int64(len(p)),
		rsv1:    false,
		rsv2:    false,
		rsv3:    false,
	}

	if err := w.writeFrameHeader(header); err != nil {
		return err
	}

	if len(p) > 0 {
		if _, err := w.writer.Write(p); err != nil {
			return err
		}
	}

	return w.writer.Flush()
}

func (w *wsConn) Close() error {
	w.sendCloseFrame(CloseNormalClosure, "")
	return w.conn.Close()
}

func (w *wsConn) CloseWithCode(code WebSocketCloseCode, reason string) error {
	w.sendCloseFrame(code, reason)
	return w.conn.Close()
}

func (w *wsConn) writePong(p []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	if !w.writeDeadline.IsZero() {
		if err := w.conn.SetWriteDeadline(w.writeDeadline); err != nil {
			return err
		}
		defer func() {
			_ = w.conn.SetWriteDeadline(time.Time{})
		}()
	}

	header := wsFrameHeader{
		fin:     true,
		opcode:  WebSocketPongMessage,
		mask:    false,
		length:  int64(len(p)),
		rsv1:    false,
		rsv2:    false,
		rsv3:    false,
	}

	if err := w.writeFrameHeader(header); err != nil {
		return err
	}

	if len(p) > 0 {
		if _, err := w.writer.Write(p); err != nil {
			return err
		}
	}

	return w.writer.Flush()
}

func (w *wsConn) sendCloseFrame(code WebSocketCloseCode, reason string) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	var payload []byte
	if code != CloseNoStatusReceived {
		payload = make([]byte, 2+len(reason))
		binary.BigEndian.PutUint16(payload[:2], uint16(code))
		copy(payload[2:], reason)
	}

	if !w.writeDeadline.IsZero() {
		if err := w.conn.SetWriteDeadline(w.writeDeadline); err != nil {
			return err
		}
		defer func() {
			_ = w.conn.SetWriteDeadline(time.Time{})
		}()
	}

	header := wsFrameHeader{
		fin:     true,
		opcode:  WebSocketCloseMessage,
		mask:    false,
		length:  int64(len(payload)),
		rsv1:    false,
		rsv2:    false,
		rsv3:    false,
	}

	if err := w.writeFrameHeader(header); err != nil {
		return err
	}

	if len(payload) > 0 {
		if _, err := w.writer.Write(payload); err != nil {
			return err
		}
	}

	return w.writer.Flush()
}

type wsFrameHeader struct {
	fin     bool
	rsv1    bool
	rsv2    bool
	rsv3    bool
	opcode  WebSocketMessageType
	mask    bool
	length  int64
	maskKey [4]byte
}

func (w *wsConn) readFrameHeader() (wsFrameHeader, error) {
	firstByte, err := w.reader.ReadByte()
	if err != nil {
		return wsFrameHeader{}, err
	}

	secondByte, err := w.reader.ReadByte()
	if err != nil {
		return wsFrameHeader{}, err
	}

	header := wsFrameHeader{
		fin:    (firstByte & 0x80) != 0,
		rsv1:   (firstByte & 0x40) != 0,
		rsv2:   (firstByte & 0x20) != 0,
		rsv3:   (firstByte & 0x10) != 0,
		opcode: WebSocketMessageType(firstByte & 0x0F),
		mask:   (secondByte & 0x80) != 0,
	}

	lengthByte := int(secondByte & 0x7F)
	switch lengthByte {
	case 126:
		buf := make([]byte, 2)
		if _, err := io.ReadFull(w.reader, buf); err != nil {
			return wsFrameHeader{}, err
		}
		header.length = int64(binary.BigEndian.Uint16(buf))
	case 127:
		buf := make([]byte, 8)
		if _, err := io.ReadFull(w.reader, buf); err != nil {
			return wsFrameHeader{}, err
		}
		length := binary.BigEndian.Uint64(buf)
		if length > uint64(maxFrameSize) {
			return wsFrameHeader{}, ErrWebSocketMessageTooLarge
		}
		header.length = int64(length)
	default:
		header.length = int64(lengthByte)
	}

	if header.mask {
		if _, err := io.ReadFull(w.reader, header.maskKey[:]); err != nil {
			return wsFrameHeader{}, err
		}
	}

	return header, nil
}

func (w *wsConn) readPayload(header wsFrameHeader) ([]byte, error) {
	if header.length == 0 {
		return nil, nil
	}

	payload := make([]byte, int(header.length))
	if _, err := io.ReadFull(w.reader, payload); err != nil {
		return nil, err
	}

	if header.mask {
		for i := range payload {
			payload[i] ^= header.maskKey[i%4]
		}
	}

	return payload, nil
}

func (w *wsConn) writeFrameHeader(header wsFrameHeader) error {
	firstByte := byte(0)
	if header.fin {
		firstByte |= 0x80
	}
	if header.rsv1 {
		firstByte |= 0x40
	}
	if header.rsv2 {
		firstByte |= 0x20
	}
	if header.rsv3 {
		firstByte |= 0x10
	}
	firstByte |= byte(header.opcode)
	if err := w.writer.WriteByte(firstByte); err != nil {
		return err
	}

	secondByte := byte(0)
	if header.mask {
		secondByte |= 0x80
	}

	switch {
	case header.length <= 125:
		secondByte |= byte(header.length)
		if err := w.writer.WriteByte(secondByte); err != nil {
			return err
		}
	case header.length <= 65535:
		secondByte |= 126
		if err := w.writer.WriteByte(secondByte); err != nil {
			return err
		}
		lenBuf := make([]byte, 2)
		binary.BigEndian.PutUint16(lenBuf, uint16(header.length))
		if _, err := w.writer.Write(lenBuf); err != nil {
			return err
		}
	default:
		secondByte |= 127
		if err := w.writer.WriteByte(secondByte); err != nil {
			return err
		}
		lenBuf := make([]byte, 8)
		binary.BigEndian.PutUint64(lenBuf, uint64(header.length))
		if _, err := w.writer.Write(lenBuf); err != nil {
			return err
		}
	}

	if header.mask {
		if _, err := w.writer.Write(header.maskKey[:]); err != nil {
			return err
		}
	}

	return nil
}

func (w *wsConn) isValidCloseCode(code WebSocketCloseCode) bool {
	if code >= 3000 && code <= 4999 {
		return true
	}

	switch code {
	case CloseNormalClosure,
		CloseGoingAway,
		CloseProtocolError,
		CloseUnsupportedData,
		CloseNoStatusReceived,
		CloseAbnormalClosure,
		CloseInvalidFramePayload,
		ClosePolicyViolation,
		CloseMessageTooBig,
		CloseMandatoryExtension,
		CloseInternalServerErr,
		CloseServiceRestart,
		CloseTryAgainLater,
		CloseTLSHandshake:
		return true
	default:
		return false
	}
}

func (w *wsConn) isValidClosePayload(code WebSocketCloseCode, payload []byte) bool {
	if len(payload) == 0 {
		return true
	}
	if len(payload) == 1 {
		return false
	}
	if len(payload) > 125 {
		return false
	}
	return true
}

type WebSocketUpgrader struct {
	HandshakeTimeout time.Duration
	ReadBufferSize   int
	WriteBufferSize  int
	Subprotocols     []string
	Error            func(c *Context, status int, reason error)
	CheckOrigin      func(r *http.Request) bool
}

var DefaultWebSocketUpgrader = &WebSocketUpgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
}

func (u *WebSocketUpgrader) Upgrade(c *Context) (WebSocketConn, error) {
	r := c.Request()
	w := c.Response()

	if !tokenListContainsValue(r.Header, HeaderConnection, "upgrade") {
		return u.returnError(c, http.StatusBadRequest, errors.New("websocket: the client is not using the websocket protocol: 'upgrade' token not found in 'Connection' header"))
	}

	if !tokenListContainsValue(r.Header, HeaderUpgrade, "websocket") {
		return u.returnError(c, http.StatusBadRequest, errors.New("websocket: the client is not using the websocket protocol: 'websocket' token not found in 'Upgrade' header"))
	}

	if r.Method != http.MethodGet {
		return u.returnError(c, http.StatusMethodNotAllowed, errors.New("websocket: request method is not GET"))
	}

	if !headerValuesContains(r.Header, "Sec-Websocket-Version", "13") {
		w.Header().Set("Sec-Websocket-Version", "13")
		return u.returnError(c, http.StatusUpgradeRequired, errors.New("websocket: version mismatch"))
	}

	challengeKey := r.Header.Get("Sec-Websocket-Key")
	if challengeKey == "" {
		return u.returnError(c, http.StatusBadRequest, errors.New("websocket: not a websocket handshake: 'Sec-WebSocket-Key' header is missing or blank"))
	}

	if u.CheckOrigin != nil && !u.CheckOrigin(r) {
		return u.returnError(c, http.StatusForbidden, errors.New("websocket: origin not allowed"))
	}

	var subprotocol string
	if len(u.Subprotocols) > 0 {
		clientProtocols := r.Header["Sec-Websocket-Protocol"]
		for _, serverProtocol := range u.Subprotocols {
			for _, cp := range clientProtocols {
				if tokenListContainsValueStr(cp, serverProtocol) {
					subprotocol = serverProtocol
					break
				}
			}
			if subprotocol != "" {
				break
			}
		}
	}

	h, ok := w.(http.Hijacker)
	if !ok {
		return u.returnError(c, http.StatusInternalServerError, errors.New("websocket: response does not implement http.Hijacker"))
	}

	conn, brw, err := h.Hijack()
	if err != nil {
		return u.returnError(c, http.StatusInternalServerError, fmt.Errorf("websocket: hijack failed: %w", err))
	}

	if brw.Reader.Buffered() > 0 {
		_ = conn.Close()
		return u.returnError(c, http.StatusBadRequest, errors.New("websocket: client sent data before handshake was complete"))
	}

	if u.HandshakeTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(u.HandshakeTimeout))
		defer func() {
			_ = conn.SetDeadline(time.Time{})
		}()
	}

	acceptKey := computeAcceptKey(challengeKey)

	respHeader := w.Header()
	respHeader.Set(HeaderUpgrade, "websocket")
	respHeader.Set(HeaderConnection, "Upgrade")
	respHeader.Set("Sec-Websocket-Accept", acceptKey)
	if subprotocol != "" {
		respHeader.Set("Sec-Websocket-Protocol", subprotocol)
	}

	responseLine := "HTTP/1.1 101 Switching Protocols\r\n"
	if _, err := brw.WriteString(responseLine); err != nil {
		_ = conn.Close()
		return nil, err
	}

	if err := respHeader.Write(brw); err != nil {
		_ = conn.Close()
		return nil, err
	}

	if _, err := brw.WriteString("\r\n"); err != nil {
		_ = conn.Close()
		return nil, err
	}

	if err := brw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return newWebSocketConn(conn, brw.Reader, brw.Writer), nil
}

func (u *WebSocketUpgrader) returnError(c *Context, status int, reason error) (WebSocketConn, error) {
	if u.Error != nil {
		u.Error(c, status, reason)
	} else {
		http.Error(c.Response(), http.StatusText(status), status)
	}
	return nil, reason
}

func computeAcceptKey(challengeKey string) string {
	h := sha1.New()
	h.Write([]byte(challengeKey))
	h.Write([]byte(webSocketGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func tokenListContainsValue(header http.Header, name string, value string) bool {
	for _, v := range header[name] {
		if tokenListContainsValueStr(v, value) {
			return true
		}
	}
	return false
}

func tokenListContainsValueStr(headerValue string, value string) bool {
	for _, s := range strings.Split(headerValue, ",") {
		if strings.EqualFold(strings.TrimSpace(s), value) {
			return true
		}
	}
	return false
}

func headerValuesContains(header http.Header, name string, value string) bool {
	for _, v := range header[name] {
		if strings.EqualFold(v, value) {
			return true
		}
	}
	return false
}

func (c *Context) WebSocket() (WebSocketConn, error) {
	return DefaultWebSocketUpgrader.Upgrade(c)
}
