// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	ErrWebSocketUpgradeFailed = errors.New("websocket upgrade failed")
	ErrWebSocketClosed        = errors.New("websocket connection closed")
)

const (
	webSocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

type WebSocketMessageType int

const (
	WebSocketTextMessage   WebSocketMessageType = 1
	WebSocketBinaryMessage WebSocketMessageType = 2
	WebSocketCloseMessage  WebSocketMessageType = 8
	WebSocketPingMessage   WebSocketMessageType = 9
	WebSocketPongMessage   WebSocketMessageType = 10
)

type WebSocketConn interface {
	ReadMessage() (messageType WebSocketMessageType, p []byte, err error)
	WriteMessage(messageType WebSocketMessageType, p []byte) error
	Close() error
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	RemoteAddr() net.Addr
	LocalAddr() net.Addr
}

type wsConn struct {
	conn          net.Conn
	reader        *bufio.Reader
	writer        *bufio.Writer
	readDeadline  time.Time
	writeDeadline time.Time
	mu            sync.Mutex
}

func newWebSocketConn(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer) WebSocketConn {
	return &wsConn{
		conn:   conn,
		reader: reader,
		writer: writer,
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

func (w *wsConn) ReadMessage() (WebSocketMessageType, []byte, error) {
	for {
		header, err := w.readFrameHeader()
		if err != nil {
			return 0, nil, err
		}

		payload, err := w.readPayload(header)
		if err != nil {
			return 0, nil, err
		}

		switch header.opcode {
		case WebSocketTextMessage, WebSocketBinaryMessage:
			return header.opcode, payload, nil
		case WebSocketCloseMessage:
			return WebSocketCloseMessage, payload, ErrWebSocketClosed
		case WebSocketPingMessage:
			if err := w.WriteMessage(WebSocketPongMessage, payload); err != nil {
				return 0, nil, err
			}
		case WebSocketPongMessage:
		default:
			if header.fin {
				continue
			}
		}
	}
}

func (w *wsConn) WriteMessage(messageType WebSocketMessageType, p []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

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
		length:  len(p),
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
	return w.conn.Close()
}

type wsFrameHeader struct {
	fin     bool
	opcode  WebSocketMessageType
	mask    bool
	length  int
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
		opcode: WebSocketMessageType(firstByte & 0x0F),
		mask:   (secondByte & 0x80) != 0,
	}

	length := int(secondByte & 0x7F)
	switch length {
	case 126:
		buf := make([]byte, 2)
		if _, err := io.ReadFull(w.reader, buf); err != nil {
			return wsFrameHeader{}, err
		}
		header.length = int(buf[0])<<8 | int(buf[1])
	case 127:
		buf := make([]byte, 8)
		if _, err := io.ReadFull(w.reader, buf); err != nil {
			return wsFrameHeader{}, err
		}
		header.length = int(buf[4])<<24 | int(buf[5])<<16 | int(buf[6])<<8 | int(buf[7])
	default:
		header.length = length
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

	payload := make([]byte, header.length)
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
		if err := w.writer.WriteByte(byte(header.length >> 8)); err != nil {
			return err
		}
		if err := w.writer.WriteByte(byte(header.length)); err != nil {
			return err
		}
	default:
		secondByte |= 127
		if err := w.writer.WriteByte(secondByte); err != nil {
			return err
		}
		for i := 0; i < 4; i++ {
			if err := w.writer.WriteByte(0); err != nil {
				return err
			}
		}
		if err := w.writer.WriteByte(byte(header.length >> 24)); err != nil {
			return err
		}
		if err := w.writer.WriteByte(byte(header.length >> 16)); err != nil {
			return err
		}
		if err := w.writer.WriteByte(byte(header.length >> 8)); err != nil {
			return err
		}
		if err := w.writer.WriteByte(byte(header.length)); err != nil {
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

type WebSocketUpgrader struct {
	HandshakeTimeout time.Duration
	ReadBufferSize   int
	WriteBufferSize  int
	Subprotocols     []string
	Error            func(c *Context, status int, reason error)
	CheckOrigin      func(r *http.Request) bool
}

var DefaultWebSocketUpgrader = &WebSocketUpgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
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
