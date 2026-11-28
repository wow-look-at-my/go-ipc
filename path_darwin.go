// path_darwin.go holds runtimeDir.

package ipc

import (
	"os"
	"path/filepath"
	"sync"
)

// runtimeDir holds the FIFOs that back named events, and the sockets that
// track live processes. macOS has no /dev/shm.
func runtimeDir() string {
	dirOnce.Do(func() {
		base, err := os.UserCacheDir()
		if err != nil {
			dir = os.TempDir()
			return
		}
		dir = filepath.Join(base, "gosmopolitan", "go-ipc")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			dir = os.TempDir()
		}
	})
	return dir
}

var (
	dirOnce sync.Once
	dir     string
)

// segmentDir is where go-shm keeps a segment file on this host.
var segmentDir = os.TempDir

func eventPath(name string) string {
	return filepath.Join(runtimeDir(), "go-ipc-"+name+".event")
}
