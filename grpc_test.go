// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
)

type mockGRPCServer struct {
	serveHTTPCalled bool
	lastResponse     http.ResponseWriter
	lastRequest      *http.Request
}

func (m *mockGRPCServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.serveHTTPCalled = true
	m.lastResponse = w
	m.lastRequest = r
	w.WriteHeader(http.StatusOK)
}

func TestIsGRPC(t *testing.T) {
	tests := []struct {
		name       string
		protoMajor int
		headers    http.Header
		expected   bool
	}{
		{
			name:       "valid grpc request",
			protoMajor: 2,
			headers: http.Header{
				HeaderContentType: {"application/grpc"},
			},
			expected: true,
		},
		{
			name:       "grpc with proto",
			protoMajor: 2,
			headers: http.Header{
				HeaderContentType: {"application/grpc+proto"},
			},
			expected: true,
		},
		{
			name:       "http 1.1 with grpc content type",
			protoMajor: 1,
			headers: http.Header{
				HeaderContentType: {"application/grpc"},
			},
			expected: false,
		},
		{
			name:       "http 2 without grpc content type",
			protoMajor: 2,
			headers: http.Header{
				HeaderContentType: {"application/json"},
			},
			expected: false,
		},
		{
			name:       "no content type",
			protoMajor: 2,
			headers:    http.Header{},
			expected:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{
				ProtoMajor: tt.protoMajor,
				Header:     tt.headers,
			}
			c := &Context{request: req}
			assert.Equal(t, tt.expected, c.IsGRPC())
		})
	}
}

func TestGRPCMethod(t *testing.T) {
	e := New()

	req := httptest.NewRequest(http.MethodPost, "/service/Method", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	assert.Equal(t, "/service/Method", c.GRPCMethod())
}

func TestGRPCService(t *testing.T) {
	e := New()

	tests := []struct {
		name     string
		path     string
		expected string
	}{
		{
			name:     "valid service method path",
			path:     "/package.Service/Method",
			expected: "package.Service",
		},
		{
			name:     "simple path",
			path:     "/Service/Method",
			expected: "Service",
		},
		{
			name:     "single segment",
			path:     "/service",
			expected: "service",
		},
		{
			name:     "empty path",
			path:     "/",
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tt.path, nil)
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			assert.Equal(t, tt.expected, c.GRPCService())
		})
	}

	t.Run("no leading slash", func(t *testing.T) {
		req := &http.Request{
			URL: &url.URL{Path: "service/method"},
		}
		c := &Context{request: req}
		assert.Equal(t, "method", c.GRPCService())
	})
}

func TestGRPCMethodName(t *testing.T) {
	e := New()

	tests := []struct {
		name     string
		path     string
		expected string
	}{
		{
			name:     "valid service method path",
			path:     "/package.Service/MethodName",
			expected: "MethodName",
		},
		{
			name:     "simple path",
			path:     "/Service/Method",
			expected: "Method",
		},
		{
			name:     "single segment",
			path:     "/service",
			expected: "",
		},
		{
			name:     "empty path",
			path:     "/",
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tt.path, nil)
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			assert.Equal(t, tt.expected, c.GRPCMethodName())
		})
	}
}

func TestGRPCHeaders(t *testing.T) {
	e := New()

	req := httptest.NewRequest(http.MethodPost, "/service/Method", nil)
	req.Header.Set("grpc-encoding", "gzip")
	req.Header.Set("grpc-accept-encoding", "gzip, deflate")
	req.Header.Set("grpc-message-type", "example.Message")
	req.Header.Set(HeaderContentType, "application/grpc+proto")

	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	assert.Equal(t, "application/grpc+proto", c.GRPCContentType())
	assert.Equal(t, "gzip", c.GRPCEncoding())
	assert.Equal(t, "gzip, deflate", c.GRPCAcceptEncoding())
	assert.Equal(t, "example.Message", c.GRPCMessageEncoding())
}

func TestSetGRPCStatus(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	c.SetGRPCStatus("0")

	assert.Equal(t, "0", rec.Header().Get("grpc-status"))
}

func TestSetGRPCMessage(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	c.SetGRPCMessage("test message")

	assert.Equal(t, "test message", rec.Header().Get("grpc-message"))
}

func TestSetGRPCEncoding(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	c.SetGRPCEncoding("gzip")

	assert.Equal(t, "gzip", rec.Header().Get("grpc-encoding"))
}

func TestSetGRPCContentType(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	c.SetGRPCContentType("application/grpc+proto")

	assert.Equal(t, "application/grpc+proto", rec.Header().Get(HeaderContentType))
}

func TestNewGRPCError(t *testing.T) {
	err := NewGRPCError("2", "Unknown error")

	assert.NotNil(t, err)
	assert.Equal(t, "2", err.Code)
	assert.Equal(t, "Unknown error", err.Message)
	assert.Equal(t, "Unknown error", err.Error())
}

func TestSendGRPCError(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	err := NewGRPCError("3", "Invalid argument")

	sendErr := c.SendGRPCError(err)
	assert.NoError(t, sendErr)

	assert.Equal(t, "3", rec.Header().Get("grpc-status"))
	assert.Equal(t, "Invalid argument", rec.Header().Get("grpc-message"))
}

func TestWrapGRPCServer(t *testing.T) {
	e := New()
	mockGRPC := &mockGRPCServer{}

	handler := e.WrapGRPCServer(mockGRPC)
	assert.NotNil(t, handler)
}

func TestWrapGRPCServer_ServeHTTP_GRPC(t *testing.T) {
	e := New()
	e.GET("/", func(c *Context) error {
		return c.String(http.StatusOK, "echo")
	})

	mockGRPC := &mockGRPCServer{}
	handler := e.WrapGRPCServer(mockGRPC)

	req := httptest.NewRequest(http.MethodPost, "/service/Method", nil)
	req.ProtoMajor = 2
	req.Header.Set(HeaderContentType, "application/grpc")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	assert.True(t, mockGRPC.serveHTTPCalled)
}

func TestWrapGRPCServer_ServeHTTP_NonGRPC(t *testing.T) {
	e := New()
	e.GET("/", func(c *Context) error {
		return c.String(http.StatusOK, "echo response")
	})

	mockGRPC := &mockGRPCServer{}
	handler := e.WrapGRPCServer(mockGRPC)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	assert.False(t, mockGRPC.serveHTTPCalled)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "echo response", rec.Body.String())
}

func TestNewGRPCStream(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/service/Method", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	stream := NewGRPCStream(c)

	assert.NotNil(t, stream)
}

func TestGRPCStream_ReadWrite(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/service/Method", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	stream := NewGRPCStream(c)

	testData := []byte("test data")
	n, err := stream.Write(testData)
	assert.NoError(t, err)
	assert.Equal(t, len(testData), n)
}

func TestGRPCStream_Close(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/service/Method", nil)
	rec := httptest.NewRecorder()

	c := e.NewContext(req, rec)
	stream := NewGRPCStream(c)

	err := stream.Close()
	assert.NoError(t, err)
}

func TestGRPCConfig(t *testing.T) {
	mockGRPC := &mockGRPCServer{}
	config := GRPCConfig{
		GRPCServer: mockGRPC,
	}

	assert.Equal(t, mockGRPC, config.GRPCServer)
}

func TestErrGRPCNotRegistered(t *testing.T) {
	assert.NotNil(t, ErrGRPCNotRegistered)
	assert.Contains(t, ErrGRPCNotRegistered.Error(), "gRPC server not registered")
}
