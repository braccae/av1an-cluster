package events

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMemoryBusFanoutAndUnsubscribe(t *testing.T) {
	bus := NewMemoryBus()
	defer func() { _ = bus.Close() }()

	ch1, unsub1, err := bus.Subscribe(context.Background())
	if err != nil {
		t.Fatalf("Subscribe 1: %v", err)
	}
	ch2, unsub2, err := bus.Subscribe(context.Background())
	if err != nil {
		t.Fatalf("Subscribe 2: %v", err)
	}
	defer unsub2()

	if err := bus.Publish(context.Background(), "job_enqueued"); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	for i, ch := range []<-chan string{ch1, ch2} {
		select {
		case got := <-ch:
			if got != "job_enqueued" {
				t.Fatalf("sub %d got %q, want job_enqueued", i, got)
			}
		case <-time.After(time.Second):
			t.Fatalf("sub %d timed out", i)
		}
	}

	unsub1()
	if _, ok := <-ch1; ok {
		t.Fatalf("expected ch1 closed after unsubscribe")
	}
}

func TestNormalizeRedisURL(t *testing.T) {
	if got := normalizeRedisURL("valkey://127.0.0.1:6379/0"); got != "redis://127.0.0.1:6379/0" {
		t.Fatalf("unexpected valkey url normalization: %q", got)
	}
	if got := normalizeRedisURL("valkeys://user:pass@host:6380"); got != "rediss://user:pass@host:6380" {
		t.Fatalf("unexpected valkeys url normalization: %q", got)
	}
}

// miniRESPServer is an in-process minimal RESP2 server supporting PING, CLIENT, HELLO, SUBSCRIBE, PUBLISH.
type miniRESPServer struct {
	ln   net.Listener
	mu   sync.Mutex
	subs map[string][]net.Conn
}

func startMiniRESPServer(t *testing.T) *miniRESPServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &miniRESPServer{
		ln:   ln,
		subs: make(map[string][]net.Conn),
	}
	go s.acceptLoop()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *miniRESPServer) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *miniRESPServer) handleConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		args, err := readRESPArray(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "HELLO":
			_, _ = conn.Write([]byte("-ERR unknown command 'HELLO'\r\n"))
		case "CLIENT":
			_, _ = conn.Write([]byte("+OK\r\n"))
		case "PING":
			_, _ = conn.Write([]byte("+PONG\r\n"))
		case "SUBSCRIBE":
			if len(args) < 2 {
				continue
			}
			ch := args[1]
			s.mu.Lock()
			s.subs[ch] = append(s.subs[ch], conn)
			s.mu.Unlock()
			resp := fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(ch), ch)
			_, _ = conn.Write([]byte(resp))
		case "PUBLISH":
			if len(args) < 3 {
				_, _ = conn.Write([]byte(":0\r\n"))
				continue
			}
			ch, payload := args[1], args[2]
			msg := fmt.Sprintf("*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(ch), ch, len(payload), payload)
			s.mu.Lock()
			conns := append([]net.Conn(nil), s.subs[ch]...)
			s.mu.Unlock()
			for _, subConn := range conns {
				_, _ = subConn.Write([]byte(msg))
			}
			_, _ = conn.Write([]byte(fmt.Sprintf(":%d\r\n", len(conns))))
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "*") {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimSpace(lenLine)[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func TestRedisBusPubSubWithValkeyURL(t *testing.T) {
	srv := startMiniRESPServer(t)

	bus, err := NewRedisBus("valkey://"+srv.ln.Addr().String()+"/0", "test:events")
	if err != nil {
		t.Fatalf("NewRedisBus: %v", err)
	}
	defer func() { _ = bus.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := bus.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	ch, unsub, err := bus.Subscribe(ctx)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()

	if err := bus.Publish(ctx, "job_done"); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case got := <-ch:
		if got != "job_done" {
			t.Fatalf("got %q, want job_done", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for pubsub message")
	}
}
