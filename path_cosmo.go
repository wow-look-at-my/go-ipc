//go:build cosmo

// path_cosmo.go holds runtimeDir.

package ipc

import (
	"os"
	"path/filepath"
)

// runtimeDir holds the FIFOs that back named events.
func runtimeDir() string {
	if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
		return "/dev/shm"
	}
	return os.TempDir()
}

// segmentDir is where go-shm keeps a segment file on this host. It makes the same choice as runtimeDir.
var segmentDir = runtimeDir

func eventPath(name string) string {
	return filepath.Join(runtimeDir(), "go-ipc-"+name+".event")
}
