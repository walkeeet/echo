// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

var (
	ErrSSEFlushNotSupported = errors.New("server-sent events: response writer does not support flushing")
)

type SSEEvent struct {
	ID    string
	Event string
	Data  string
	Retry int
}

type SSEWriter interface {
	Send(event SSEEvent) error
	SendString(data string) error
	SendComment(comment string) error
	Flush() error
	Close() error
	ResponseWriter() http.ResponseWriter
}

type sseWriter struct {
	w           http.ResponseWriter
	controller  *http.ResponseController
	initialized bool
}

func NewSSEWriter(w http.ResponseWriter) (SSEWriter, error) {
	controller := http.NewResponseController(w)
	return &sseWriter{
		w:          w,
		controller: controller,
	}, nil
}

func (s *sseWriter) initialize() error {
	if s.initialized {
		return nil
	}

	header := s.w.Header()
	header.Set(HeaderContentType, "text/event-stream")
	header.Set(HeaderCacheControl, "no-cache")
	header.Set(HeaderConnection, "keep-alive")
	header.Set("X-Accel-Buffering", "no")

	s.w.WriteHeader(http.StatusOK)
	s.initialized = true

	return s.flush()
}

func (s *sseWriter) Send(event SSEEvent) error {
	if err := s.initialize(); err != nil {
		return err
	}

	var builder strings.Builder

	if event.ID != "" {
		builder.WriteString(fmt.Sprintf("id: %s\n", escapeSSEField(event.ID)))
	}

	if event.Event != "" {
		builder.WriteString(fmt.Sprintf("event: %s\n", escapeSSEField(event.Event)))
	}

	if event.Retry > 0 {
		builder.WriteString(fmt.Sprintf("retry: %d\n", event.Retry))
	}

	if event.Data != "" {
		lines := strings.Split(event.Data, "\n")
		for _, line := range lines {
			builder.WriteString(fmt.Sprintf("data: %s\n", escapeSSEField(line)))
		}
	}

	builder.WriteString("\n")

	if _, err := s.w.Write([]byte(builder.String())); err != nil {
		return err
	}

	return s.flush()
}

func (s *sseWriter) SendString(data string) error {
	return s.Send(SSEEvent{Data: data})
}

func (s *sseWriter) SendComment(comment string) error {
	if err := s.initialize(); err != nil {
		return err
	}

	lines := strings.Split(comment, "\n")
	for _, line := range lines {
		if _, err := s.w.Write([]byte(fmt.Sprintf(": %s\n", escapeSSEField(line)))); err != nil {
			return err
		}
	}

	if _, err := s.w.Write([]byte("\n")); err != nil {
		return err
	}

	return s.flush()
}

func (s *sseWriter) Flush() error {
	return s.flush()
}

func (s *sseWriter) flush() error {
	err := s.controller.Flush()
	if err != nil && errors.Is(err, http.ErrNotSupported) {
		return ErrSSEFlushNotSupported
	}
	return err
}

func (s *sseWriter) Close() error {
	return nil
}

func (s *sseWriter) ResponseWriter() http.ResponseWriter {
	return s.w
}

func escapeSSEField(s string) string {
	var builder strings.Builder
	for _, r := range s {
		switch r {
		case '\n':
		case '\r':
		default:
			builder.WriteRune(r)
		}
	}
	return builder.String()
}

func (c *Context) SSE() (SSEWriter, error) {
	return NewSSEWriter(c.Response())
}

func (c *Context) IsSSE() bool {
	accept := c.request.Header.Get(HeaderAccept)
	return strings.Contains(accept, "text/event-stream")
}

type SSEStreamer struct {
	writer SSEWriter
}

func NewSSEStreamer(w SSEWriter) *SSEStreamer {
	return &SSEStreamer{writer: w}
}

func (s *SSEStreamer) SendMessage(data string) error {
	return s.writer.SendString(data)
}

func (s *SSEStreamer) SendEvent(event SSEEvent) error {
	return s.writer.Send(event)
}

func (s *SSEStreamer) SendJSON(eventName string, data any) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return s.writer.Send(SSEEvent{
		Event: eventName,
		Data:  string(jsonData),
	})
}

func (s *SSEStreamer) Flush() error {
	return s.writer.Flush()
}

func (s *SSEStreamer) Close() error {
	return s.writer.Close()
}
