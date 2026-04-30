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

const (
	grpcContentType = "application/grpc"
)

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

func isGRPCRequest(r *http.Request) bool {
	contentType := r.Header.Get(HeaderContentType)
	return r.ProtoMajor == 2 && strings.HasPrefix(contentType, grpcContentType)
}

func (c *Context) IsGRPC() bool {
	return isGRPCRequest(c.request)
}

type GRPCConfig struct {
	GRPCServer GRPCServer
}

func (e *Echo) WrapGRPCServer(grpcServer GRPCServer) http.Handler {
	return &grpcHandler{
		echo:       e,
		grpcServer: grpcServer,
	}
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
