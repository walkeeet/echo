// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"io"
	"net/http"
	"strings"
)

var (
	ErrGRPCNotRegistered = NewHTTPError(http.StatusInternalServerError, "gRPC server not registered")
)

var grpcContentTypes = []string{
	"application/grpc",
	"application/grpc+proto",
	"application/grpc+json",
	"application/grpc-web",
	"application/grpc-web+proto",
	"application/grpc-web+json",
	"application/grpc-web-text",
	"application/grpc-web-text+proto",
	"application/grpc-web-text+json",
}

var grpcWebContentTypes = map[string]bool{
	"application/grpc-web":           true,
	"application/grpc-web+proto":     true,
	"application/grpc-web+json":      true,
	"application/grpc-web-text":      true,
	"application/grpc-web-text+proto": true,
	"application/grpc-web-text+json":  true,
}

func isGRPCContentType(contentType string) bool {
	for _, ct := range grpcContentTypes {
		if strings.HasPrefix(contentType, ct) {
			nextIdx := len(ct)
			if nextIdx >= len(contentType) {
				return true
			}
			nextChar := contentType[nextIdx]
			if nextChar == '+' || nextChar == ';' || nextChar == ' ' {
				return true
			}
		}
	}
	return false
}

func isGRPCWebContentType(contentType string) bool {
	for ct := range grpcWebContentTypes {
		if strings.HasPrefix(contentType, ct) {
			nextIdx := len(ct)
			if nextIdx >= len(contentType) {
				return true
			}
			nextChar := contentType[nextIdx]
			if nextChar == '+' || nextChar == ';' || nextChar == ' ' {
				return true
			}
		}
	}
	return false
}

func isGRPCRequest(r *http.Request) bool {
	contentType := r.Header.Get(HeaderContentType)
	if !isGRPCContentType(contentType) {
		return false
	}
	if isGRPCWebContentType(contentType) {
		return true
	}
	return r.ProtoMajor == 2
}

type GRPCServer interface {
	ServeHTTP(w http.ResponseWriter, r *http.Request)
}

type grpcHandler struct {
	echo       *Echo
	grpcServer GRPCServer
}

func (g *grpcHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if isGRPCRequest(r) {
		g.grpcServer.ServeHTTP(w, r)
		return
	}
	g.echo.ServeHTTP(w, r)
}

func (e *Echo) RegisterGRPCServer(grpcServer GRPCServer) {
	e.grpcServer = grpcServer
}

func (e *Echo) GRPCServer() GRPCServer {
	return e.grpcServer
}

func (e *Echo) WrapGRPCServer(grpcServer GRPCServer) http.Handler {
	return &grpcHandler{
		echo:       e,
		grpcServer: grpcServer,
	}
}

func (c *Context) IsGRPC() bool {
	return isGRPCRequest(c.request)
}

type GRPCConfig struct {
	GRPCServer GRPCServer
}

type GRPCHandlerFunc func(c *Context) error

func GRPCStreamReader(c *Context) io.Reader {
	return c.Request().Body
}

func GRPCStreamWriter(c *Context) io.Writer {
	return c.Response()
}

func (c *Context) GRPCMethod() string {
	return c.Request().URL.Path
}

func (c *Context) GRPCService() string {
	path := c.Request().URL.Path
	parts := strings.Split(path, "/")
	if len(parts) >= 2 {
		return parts[1]
	}
	return ""
}

func (c *Context) GRPCMethodName() string {
	path := c.Request().URL.Path
	parts := strings.Split(path, "/")
	if len(parts) >= 3 {
		return parts[2]
	}
	return ""
}

func (c *Context) GRPCContentType() string {
	return c.request.Header.Get(HeaderContentType)
}

func (c *Context) GRPCAcceptEncoding() string {
	return c.request.Header.Get("grpc-accept-encoding")
}

func (c *Context) GRPCEncoding() string {
	return c.request.Header.Get("grpc-encoding")
}

func (c *Context) GRPCMessageEncoding() string {
	return c.request.Header.Get("grpc-message-type")
}

func (c *Context) GRPCMessageType() string {
	return c.request.Header.Get("grpc-message-type")
}

func (c *Context) GRPCTimeout() string {
	return c.request.Header.Get("grpc-timeout")
}

func (c *Context) SetGRPCStatus(code string) {
	c.response.Header().Set("grpc-status", code)
}

func (c *Context) SetGRPCMessage(msg string) {
	c.response.Header().Set("grpc-message", msg)
}

func (c *Context) SetGRPCContentType(ct string) {
	c.response.Header().Set(HeaderContentType, ct)
}

func (c *Context) SetGRPCEncoding(enc string) {
	c.response.Header().Set("grpc-encoding", enc)
}

func (c *Context) SetGRPCAcceptEncoding(enc string) {
	c.response.Header().Set("grpc-accept-encoding", enc)
}

type GRPCError struct {
	Code    string
	Message string
}

func (e *GRPCError) Error() string {
	return e.Message
}

func NewGRPCError(code, message string) *GRPCError {
	return &GRPCError{
		Code:    code,
		Message: message,
	}
}

func (c *Context) SendGRPCError(err *GRPCError) error {
	c.SetGRPCStatus(err.Code)
	c.SetGRPCMessage(err.Message)
	return nil
}

type GRPCStream struct {
	c *Context
}

func NewGRPCStream(c *Context) *GRPCStream {
	return &GRPCStream{c: c}
}

func (s *GRPCStream) Read(p []byte) (n int, err error) {
	return s.c.Request().Body.Read(p)
}

func (s *GRPCStream) Write(p []byte) (n int, err error) {
	return s.c.Response().Write(p)
}

func (s *GRPCStream) Close() error {
	if closer, ok := s.c.Request().Body.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func (s *GRPCStream) Flush() {
	if flusher, ok := s.c.Response().(interface{ Flush() }); ok {
		flusher.Flush()
	}
}
