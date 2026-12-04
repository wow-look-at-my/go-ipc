//go:build cosmo || darwin || linux || windows

package ipc

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTranslateKeepsAFinishedOperation checks that a deadline which fired
// beside a success does not turn the success into a timeout.
func TestTranslateKeepsAFinishedOperation(t *testing.T) {
	server, _ := newTestConnPair(t)
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(os.ErrDeadlineExceeded)
	require.NoError(t, server.translate(ctx, nil))
	require.ErrorIs(t, server.translate(ctx, context.Canceled), os.ErrDeadlineExceeded)
}

// TestReadDeadlineLosesNoBytes sets a read deadline in the past while a read
// takes a byte, again and again. net/http does this between requests on one
// connection. Every byte the peer sent must arrive.
func TestReadDeadlineLosesNoBytes(t *testing.T) {
	server, client := newTestConnPair(t)
	const rounds = 3000
	require.NoError(t, client.SetWriteDeadline(time.Now().Add(60*time.Second)))

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range rounds {
			if _, err := client.Write([]byte{byte(i)}); err != nil {
				t.Errorf("write %d: %v", i, err)
				return
			}
		}
	}()

	stop := make(chan struct{})
	var abort sync.WaitGroup
	abort.Add(1)
	go func() {
		defer abort.Done()
		for {
			select {
			case <-stop:
				return
			default:
				server.SetReadDeadline(time.Unix(1, 0))
				server.SetReadDeadline(time.Time{})
			}
		}
	}()

	got := 0
	buf := make([]byte, 1)
	limit := time.Now().Add(60 * time.Second)
	for got < rounds && time.Now().Before(limit) {
		n, err := server.Read(buf)
		if n == 1 {
			assert.Equal(t, byte(got), buf[0], "byte %d arrived out of order or after a lost one", got)
			got++
		}
		if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			require.NoError(t, err)
		}
		if err != nil {
			// The read timed out with nothing taken. Wait for the next byte with no deadline racing it.
			continue
		}
	}
	close(stop)
	abort.Wait()
	wg.Wait()
	assert.Equal(t, rounds, got, "a read that timed out took a byte with it")
}
