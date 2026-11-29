//go:build cosmo || darwin || linux || windows

package ipc

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// streamHTTP is an HTTP server on a stream listener, and a client that dials
// it.
type streamHTTP struct {
	client *http.Client

	mu     sync.Mutex
	server []*Conn
	dialed []*Conn
}

func newStreamHTTP(t *testing.T, handler http.Handler) *streamHTTP {
	t.Helper()
	name := uniqueName(t)
	l, err := ListenStream(name)
	require.NoError(t, err)

	s := &streamHTTP{}
	srv := &http.Server{
		Handler: handler,
		ConnState: func(c net.Conn, state http.ConnState) {
			if state != http.StateNew {
				return
			}
			s.mu.Lock()
			s.server = append(s.server, c.(*Conn))
			s.mu.Unlock()
		},
	}
	go srv.Serve(l)

	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			c, err := DialStream(ctx, name)
			if err != nil {
				return nil, err
			}
			s.mu.Lock()
			s.dialed = append(s.dialed, c)
			s.mu.Unlock()
			return c, nil
		},
	}
	s.client = &http.Client{Transport: transport}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		srv.Close()
	})
	return s
}

// describe reports the read side of every stream: the cursors of its ring,
// the parked receivers, and the tokens that wait in its wake handle.
func (s *streamHTTP) describe() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b strings.Builder
	for side, conns := range map[string][]*Conn{"server": s.server, "client": s.dialed} {
		for i, c := range conns {
			q := c.ch.rx
			if !q.enter() {
				fmt.Fprintf(&b, "%s stream %d: closed\n", side, i)
				continue
			}
			hdr := q.ring.hdr
			fmt.Fprintf(&b, "%s stream %d: head=%d tail=%d recvWaiters=%d tokens=%s\n",
				side, i, hdr.head.Load(), hdr.tail.Load(), hdr.recvWaiters.Load(), pendingTokens(q.notEmpty))
			q.leave()
		}
	}
	return b.String()
}

// pendingTokens counts the wakeups that no waiter took from the event. It
// takes them, so only a test that already failed calls it.
func pendingTokens(ev *Event) string {
	if ev.impl.sock != nil {
		return "socket backend"
	}
	f, err := ev.impl.dupFIFO()
	if err != nil {
		return err.Error()
	}
	defer f.Close()
	f.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	buf := make([]byte, pipeBuf)
	n, _ := f.Read(buf)
	return fmt.Sprint(n)
}

func (s *streamHTTP) post(ctx context.Context, body string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://ipc/echo", strings.NewReader(body))
	if err != nil {
		return "", err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	return string(got), err
}

// TestStreamCarriesHTTP is the load of a local HTTP API on one listener: a
// response that stays open and streams. Many short requests beside it on
// kept-alive streams. The HTTP server sets and clears a read deadline around
// every request, so each request cancels one parked read and starts another.
func TestStreamCarriesHTTP(t *testing.T) {
	const (
		rounds  = 200
		workers = 4
	)

	events := make(chan string, rounds*workers)
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		events <- string(body)
		w.Write(body)
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		for {
			select {
			case e := <-events:
				fmt.Fprintf(w, "%s\n", e)
				w.(http.Flusher).Flush()
			case <-r.Context().Done():
				return
			}
		}
	})
	s := newStreamHTTP(t, mux)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://ipc/events", nil)
	require.NoError(t, err)
	stream, err := s.client.Do(req)
	require.NoError(t, err)
	defer stream.Body.Close()

	streamed := make(chan int, 1)
	go func() {
		lines := 0
		buf := make([]byte, 4096)
		for lines < rounds*workers {
			n, err := stream.Body.Read(buf)
			lines += strings.Count(string(buf[:n]), "\n")
			if err != nil {
				break
			}
		}
		streamed <- lines
	}()

	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func() {
			for i := 0; i < rounds; i++ {
				rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
				want := fmt.Sprintf("worker-%d-round-%d", w, i)
				got, err := s.post(rctx, want)
				rcancel()
				if err == nil && got != want {
					err = fmt.Errorf("the echo of %q is %q", want, got)
				}
				if err != nil {
					errs <- fmt.Errorf("%s: %w", want, err)
					return
				}
			}
			errs <- nil
		}()
	}
	for w := 0; w < workers; w++ {
		if err := <-errs; err != nil {
			require.FailNow(t, "a request did not complete", "%v\n%s", err, s.describe())
		}
	}
	select {
	case lines := <-streamed:
		require.Equal(t, rounds*workers, lines, "the open response lost lines\n%s", s.describe())
	case <-ctx.Done():
		require.FailNow(t, "the open response stalled", "%s", s.describe())
	}
}
