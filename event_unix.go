//go:build unix

// event_unix.go holds eventImpl.

package ipc

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var signalTokens = make([]byte, pipeBuf)

// eventImpl backs an Event with a FIFO.
type eventImpl struct {
	// sock replaces the FIFO on a host that has none. See sockEvent.
	sock *sockEvent

	path  string
	write *os.File

	// gone lets signal reject a closed event without the mutex, and without a guess.
	gone atomic.Bool

	mu     sync.Mutex
	idle   []*reader
	open   []*reader
	closed bool
}

// A reader is a handle a single waiter reads through, plus the cancel
// function for it.
type reader struct {
	f      *os.File
	cancel func()
}

func newReader(f *os.File) *reader {
	r := &reader{f: f}
	r.cancel = func() { r.f.SetReadDeadline(deadlinePast) }
	return r
}

// sockHost reports a host with no FIFOs. A unix build runs on Windows only as a cosmo binary, and mkfifo fails there.
var sockHost = func() bool { return runtime.GOOS == "windows" }

func createEventImpl(name string) (*eventImpl, error) {
	if sockHost() {
		sock, err := createSockEvent(name)
		if err != nil {
			return nil, err
		}
		return &eventImpl{sock: sock}, nil
	}
	path := eventPath(name)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if err := unix.Mkfifo(path, 0o600); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, &os.PathError{Op: "mkfifo", Path: path, Err: err}
	}
	return newEventImpl(path)
}

func openEventImpl(name string) (*eventImpl, error) {
	if sockHost() {
		sock, err := openSockEvent(name)
		if err != nil {
			return nil, err
		}
		return &eventImpl{sock: sock}, nil
	}
	return newEventImpl(eventPath(name))
}

func newEventImpl(path string) (*eventImpl, error) {
	w, err := openFIFO(path)
	if err != nil {
		return nil, err
	}
	return &eventImpl{path: path, write: w}, nil
}

// openFIFO opens the FIFO nonblocking and hands the descriptor to os.NewFile.
// os.OpenFile keeps a FIFO away from the poller on darwin, so a wait there
// would hold a thread. A descriptor that is nonblocking already goes to the
// poller on every platform.
func openFIFO(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	// A pollable handle is the whole point, so prove it rather than assume
	// it. Deadline support is the observable consequence of registration
	// with the runtime poller.
	if err := f.SetReadDeadline(time.Time{}); err != nil {
		mode := "unknown"
		if info, statErr := f.Stat(); statErr == nil {
			mode = info.Mode().String()
		}
		f.Close()
		return nil, errors.Join(ErrNotPollable, fmt.Errorf("%s has mode %s: %w", path, mode, err))
	}
	return f, nil
}

// dupFIFO gives a waiter a descriptor of its own on the FIFO. It duplicates
// the write handle and does not open the path. This is because the creator
// can unlink the path while this process still waits on the FIFO.
func (e *eventImpl) dupFIFO() (*os.File, error) {
	rc, err := e.write.SyscallConn()
	if err != nil {
		return nil, err
	}
	fd := -1
	var derr error
	if cerr := rc.Control(func(w uintptr) {
		fd, derr = unix.FcntlInt(w, unix.F_DUPFD_CLOEXEC, 0)
	}); cerr != nil {
		return nil, cerr
	}
	if derr != nil {
		return nil, &os.PathError{Op: "dup", Path: e.path, Err: derr}
	}
	f := os.NewFile(uintptr(fd), e.path)
	if err := f.SetReadDeadline(time.Time{}); err != nil {
		f.Close()
		return nil, errors.Join(ErrNotPollable, fmt.Errorf("%s: %w", e.path, err))
	}
	return f, nil
}

// acquire hands out a reader, and opens a handle when none is idle. The pool
// therefore grows to the peak number of waiters this process ever had.
func (e *eventImpl) acquire() (*reader, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, ErrClosed
	}
	if n := len(e.idle); n > 0 {
		r := e.idle[n-1]
		e.idle = e.idle[:n-1]
		e.mu.Unlock()
		return r, nil
	}
	e.mu.Unlock()
	return e.openReader()
}

// openReader opens a new reader handle. Close can run while the handle is
// duplicated, and the duplicate then fails on the closed write handle. That
// failure is the event closing, so it reports ErrClosed.
func (e *eventImpl) openReader() (*reader, error) {
	f, err := e.dupFIFO()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		if f != nil {
			f.Close()
		}
		return nil, ErrClosed
	}
	if err != nil {
		return nil, err
	}
	r := newReader(f)
	e.open = append(e.open, r)
	return r, nil
}

// releaseReader returns a handle for the next waiter to use.
func (e *eventImpl) releaseReader(r *reader) {
	// A cancellation that fired late can leave a deadline in the past.
	r.f.SetReadDeadline(time.Time{})

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	e.idle = append(e.idle, r)
}

func unlinkEventImpl(name string) error {
	os.Remove(sockPath(name))
	err := os.Remove(eventPath(name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// signal writes n tokens without ever blocking the caller.
//
// A full pipe already holds more pending wakeups than there are waiters, so
// dropping the write loses nothing.
func (e *eventImpl) signal(n int) error {
	if e.sock != nil {
		return e.sock.signal(n)
	}
	if n > pipeBuf {
		n = pipeBuf
	}
	if e.gone.Load() {
		return ErrClosed
	}
	rc, err := e.write.SyscallConn()
	if err != nil {
		return err
	}
	var werr error
	cerr := rc.Write(func(fd uintptr) bool {
		_, werr = unix.Write(int(fd), signalTokens[:n])
		if errors.Is(werr, syscall.EAGAIN) || errors.Is(werr, syscall.EWOULDBLOCK) {
			werr = nil
		}
		// Reporting completion unconditionally keeps this call off the poller: a signaller must never wait for a waiter.
		return true
	})
	if cerr != nil {
		return cerr
	}
	return werr
}

// deadlinePast is any instant already gone. Setting it aborts a blocked read.
var deadlinePast = time.Unix(1, 0)

// wait parks the calling goroutine until a token arrives, ctx ends, or the
// event closes.
//
// The read runs on this waiter's own handle, so cancellation through a read
// deadline touches nothing else. A token is consumed only by a read that
// returns it, so a cancelled wait never swallows a wakeup.
func (e *eventImpl) wait(ctx context.Context) error {
	if e.sock != nil {
		return e.sock.wait(ctx)
	}
	r, err := e.acquire()
	if err != nil {
		return err
	}
	defer e.releaseReader(r)

	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, r.cancel)
		defer stop()
	}

	var buf [1]byte
	for {
		n, rerr := r.f.Read(buf[:])
		if n == 1 {
			return nil
		}
		switch {
		case rerr == nil:
			continue
		case errors.Is(rerr, os.ErrDeadlineExceeded):
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
			// A deadline with no live cancellation behind it came from an earlier waiter whose cancellation landed.
			r.f.SetReadDeadline(time.Time{})
			// A cancel that lands between the check and the reset is undone by the reset, so check again.
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
		case errors.Is(rerr, os.ErrClosed), e.gone.Load():
			// Close aborts an in-flight read by closing the handle under it.
			return ErrClosed
		default:
			return rerr
		}
	}
}

// close releases every handle. A read in flight fails, because the Go poller
// aborts a single on a closed file, which is what releases a parked waiter.
func (e *eventImpl) close() error {
	if e.sock != nil {
		return e.sock.close()
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return ErrClosed
	}
	e.closed = true
	e.gone.Store(true)
	readers := e.open
	e.open = nil
	e.idle = nil
	e.mu.Unlock()

	var err error
	for _, r := range readers {
		if cerr := r.f.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	if cerr := e.write.Close(); cerr != nil && err == nil {
		err = cerr
	}
	return err
}
