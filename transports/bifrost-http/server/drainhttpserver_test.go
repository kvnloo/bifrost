package server

import (
	"bufio"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

// A graceful stop must return in bounded time while a stream is still open:
// fasthttp's Shutdown() alone waits for the stream forever.
func TestDrainHTTPServer_ReturnsWhileAStreamIsOpen(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	srv := &fasthttp.Server{
		Handler: func(ctx *fasthttp.RequestCtx) {
			ctx.SetBodyStreamWriter(func(w *bufio.Writer) {
				w.WriteString("data: hello\n\n")
				w.Flush()
				close(started)
				<-release // the stream never ends on its own
			})
		},
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	defer close(release)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: x\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("stream handler never started")
	}

	done := make(chan error, 1)
	go func() { done <- drainHTTPServer(srv, 200*time.Millisecond) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("drain error = %v, want context deadline exceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("drainHTTPServer still blocked 5s after a 200ms budget with a stream open")
	}
}

// With nothing in flight the drain completes at once and reports success.
func TestDrainHTTPServer_IdleServerDrainsCleanly(t *testing.T) {
	srv := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetBodyString("ok") }}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	if err := drainHTTPServer(srv, 5*time.Second); err != nil {
		t.Fatalf("drain error = %v, want nil", err)
	}
}
