//go:build unix

package ipc

import (
	"fmt"
	"time"
)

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
