// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"net/http"
	"net/http/httptest"
	"testing"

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

func TestHeaderValuesContains(t *testing.T) {
	header := http.Header{
		"Sec-Websocket-Version": {"13"},
	}

	assert.True(t, headerValuesContains(header, "Sec-Websocket-Version", "13"))
	assert.False(t, headerValuesContains(header, "Sec-Websocket-Version", "8"))
	assert.True(t, headerValuesContains(header, "Sec-Websocket-Version", "13"))
}

func TestDefaultWebSocketUpgrader(t *testing.T) {
	assert.NotNil(t, DefaultWebSocketUpgrader)
	assert.Equal(t, 1024, DefaultWebSocketUpgrader.ReadBufferSize)
	assert.Equal(t, 1024, DefaultWebSocketUpgrader.WriteBufferSize)
}

func TestWebSocketMessageTypeConstants(t *testing.T) {
	assert.Equal(t, WebSocketMessageType(1), WebSocketTextMessage)
	assert.Equal(t, WebSocketMessageType(2), WebSocketBinaryMessage)
	assert.Equal(t, WebSocketMessageType(8), WebSocketCloseMessage)
	assert.Equal(t, WebSocketMessageType(9), WebSocketPingMessage)
	assert.Equal(t, WebSocketMessageType(10), WebSocketPongMessage)
}

func TestWebSocketUpgradeFailedError(t *testing.T) {
	assert.NotNil(t, ErrWebSocketUpgradeFailed)
	assert.Equal(t, "websocket upgrade failed", ErrWebSocketUpgradeFailed.Error())
}

func TestWebSocketClosedError(t *testing.T) {
	assert.NotNil(t, ErrWebSocketClosed)
	assert.Equal(t, "websocket connection closed", ErrWebSocketClosed.Error())
}

func TestWebSocketUpgrader_Upgrade_InvalidMethod(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set(HeaderConnection, "upgrade")
	req.Header.Set(HeaderUpgrade, "websocket")
	req.Header.Set("Sec-Websocket-Version", "13")
	req.Header.Set("Sec-Websocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	conn, err := DefaultWebSocketUpgrader.Upgrade(c)

	assert.Nil(t, conn)
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "request method is not GET")
}

func TestWebSocketUpgrader_Upgrade_MissingUpgradeHeader(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	conn, err := DefaultWebSocketUpgrader.Upgrade(c)

	assert.Nil(t, conn)
	assert.NotNil(t, err)
}

func TestWebSocketIsWebSocket(t *testing.T) {
	tests := []struct {
		name     string
		headers  http.Header
		expected bool
	}{
		{
			name: "valid websocket headers",
			headers: http.Header{
				HeaderUpgrade:    {"websocket"},
				HeaderConnection: {"upgrade"},
			},
			expected: true,
		},
		{
			name: "valid websocket headers case insensitive",
			headers: http.Header{
				HeaderUpgrade:    {"WebSocket"},
				HeaderConnection: {"Upgrade"},
			},
			expected: true,
		},
		{
			name: "no upgrade header",
			headers: http.Header{
				HeaderConnection: {"upgrade"},
			},
			expected: false,
		},
		{
			name: "no connection header",
			headers: http.Header{
				HeaderUpgrade: {"websocket"},
			},
			expected: false,
		},
		{
			name: "wrong upgrade value",
			headers: http.Header{
				HeaderUpgrade:    {"h2c"},
				HeaderConnection: {"upgrade"},
			},
			expected: false,
		},
		{
			name: "no headers",
			headers: http.Header{},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{Header: tt.headers}
			c := &Context{request: req}
			assert.Equal(t, tt.expected, c.IsWebSocket())
		})
	}
}
