// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsSSE(t *testing.T) {
	tests := []struct {
		name     string
		headers  http.Header
		expected bool
	}{
		{
			name: "exact text/event-stream",
			headers: http.Header{
				HeaderAccept: {"text/event-stream"},
			},
			expected: true,
		},
		{
			name: "text/event-stream with quality",
			headers: http.Header{
				HeaderAccept: {"text/event-stream;q=0.9"},
			},
			expected: true,
		},
		{
			name: "multiple accept types including sse",
			headers: http.Header{
				HeaderAccept: {"text/html, text/event-stream, application/json"},
			},
			expected: true,
		},
		{
			name: "no sse accept",
			headers: http.Header{
				HeaderAccept: {"text/html, application/json"},
			},
			expected: false,
		},
		{
			name: "no accept header",
			headers: http.Header{},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{Header: tt.headers}
			c := &Context{request: req}
			assert.Equal(t, tt.expected, c.IsSSE())
		})
	}
}

func TestSSEEvent(t *testing.T) {
	event := SSEEvent{
		ID:    "123",
		Event: "message",
		Data:  "Hello World",
		Retry: 3000,
	}

	assert.Equal(t, "123", event.ID)
	assert.Equal(t, "message", event.Event)
	assert.Equal(t, "Hello World", event.Data)
	assert.Equal(t, 3000, event.Retry)
}

func TestNewSSEWriter(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := NewSSEWriter(c.Response())

	assert.NoError(t, err)
	assert.NotNil(t, writer)
}

func TestContextSSE(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()

	assert.NoError(t, err)
	assert.NotNil(t, writer)
}

func TestSSEStreamer(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	streamer := NewSSEStreamer(writer)
	assert.NotNil(t, streamer)
}

func TestSSEStreamer_SendJSON(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	streamer := NewSSEStreamer(writer)

	data := map[string]string{"message": "Hello"}
	err = streamer.SendJSON("test", data)
	assert.NoError(t, err)

	jsonData, _ := json.Marshal(data)
	assert.Contains(t, rec.Body.String(), string(jsonData))
}

func TestEscapeSSEField(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "normal string",
			input:    "Hello World",
			expected: "Hello World",
		},
		{
			name:     "string with newline",
			input:    "Hello\nWorld",
			expected: "HelloWorld",
		},
		{
			name:     "string with carriage return",
			input:    "Hello\rWorld",
			expected: "HelloWorld",
		},
		{
			name:     "string with both newline and carriage return",
			input:    "Hello\r\nWorld",
			expected: "HelloWorld",
		},
		{
			name:     "empty string",
			input:    "",
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := escapeSSEField(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSSEWriter_ResponseWriter(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	assert.Equal(t, c.Response(), writer.ResponseWriter())
}

func TestErrSSEFlushNotSupported(t *testing.T) {
	assert.NotNil(t, ErrSSEFlushNotSupported)
	assert.Equal(t, "server-sent events: response writer does not support flushing", ErrSSEFlushNotSupported.Error())
}

func TestSSEHeaders(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	err = writer.SendString("test")
	assert.NoError(t, err)

	assert.Equal(t, "text/event-stream", rec.Header().Get(HeaderContentType))
	assert.Equal(t, "no-cache", rec.Header().Get(HeaderCacheControl))
	assert.Equal(t, "keep-alive", rec.Header().Get(HeaderConnection))
	assert.Equal(t, "no", rec.Header().Get("X-Accel-Buffering"))
}

func TestSSEEventFormat(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	event := SSEEvent{
		ID:    "1",
		Event: "update",
		Data:  "Hello\nMulti\nLine",
		Retry: 5000,
	}

	err = writer.Send(event)
	assert.NoError(t, err)

	body := rec.Body.String()
	assert.Contains(t, body, "id: 1")
	assert.Contains(t, body, "event: update")
	assert.Contains(t, body, "data: Hello")
	assert.Contains(t, body, "data: Multi")
	assert.Contains(t, body, "data: Line")
	assert.Contains(t, body, "retry: 5000")
}

func TestSSEComment(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	err = writer.SendComment("This is a comment")
	assert.NoError(t, err)

	assert.Contains(t, rec.Body.String(), ": This is a comment")
}

func TestSSEStreamer_SendMessage(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	streamer := NewSSEStreamer(writer)
	err = streamer.SendMessage("Hello World")
	assert.NoError(t, err)

	assert.Contains(t, rec.Body.String(), "data: Hello World")
}

func TestSSEStreamer_SendEvent(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	streamer := NewSSEStreamer(writer)
	event := SSEEvent{
		ID:   "123",
		Data: "Test Data",
	}
	err = streamer.SendEvent(event)
	assert.NoError(t, err)

	assert.Contains(t, rec.Body.String(), "id: 123")
	assert.Contains(t, rec.Body.String(), "data: Test Data")
}

func TestSSEStreamer_Close(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	writer, err := c.SSE()
	assert.NoError(t, err)

	streamer := NewSSEStreamer(writer)
	err = streamer.Close()
	assert.NoError(t, err)
}
