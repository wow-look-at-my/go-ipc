//go:build windows

package ipc

// pendingTokens names the backend. A semaphore has no call that reads its count.
func pendingTokens(*Event) string {
	return "semaphore backend"
}
