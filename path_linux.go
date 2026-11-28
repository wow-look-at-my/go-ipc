//go:build !cosmo

// path_linux.go holds runtimeDir.

package ipc

import "path/filepath"

// runtimeDir holds the FIFOs that back named events.
func runtimeDir() string { return "/dev/shm" }

// segmentDir is where go-shm keeps a segment file on this host.
var segmentDir = runtimeDir

func eventPath(name string) string {
	return filepath.Join(runtimeDir(), "go-ipc-"+name+".event")
}
