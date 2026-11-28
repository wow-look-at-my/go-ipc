//go:build unix

package ipc

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wow-look-at-my/go-shm"
)

// TestUnlinkLeavesTheNameASuccessorHolds closes a queue, lets a successor
// take the name, and unlinks the closed queue before the successor has
// published its instance. The name file must stay the one the successor
// locked.
func TestUnlinkLeavesTheNameASuccessorHolds(t *testing.T) {
	name := uniqueName(t)
	q, err := CreateQueue(name, WithCapacity(MinCapacity))
	require.NoError(t, err)
	require.NoError(t, q.Close())

	successor, err := lockName(name)
	require.NoError(t, err)
	t.Cleanup(func() {
		successor.release()
		removeName(name)
	})
	locked, err := successor.f.Stat()
	require.NoError(t, err)

	require.NoError(t, q.Unlink())
	now, err := os.Stat(namePath(name))
	require.NoError(t, err, "the unlink removed the name file its successor holds")
	assert.True(t, os.SameFile(locked, now))
}

// TestUnlinkRemovesTheNameNobodyHolds is the same sequence with no successor.
func TestUnlinkRemovesTheNameNobodyHolds(t *testing.T) {
	name := uniqueName(t)
	q, err := CreateQueue(name, WithCapacity(MinCapacity))
	require.NoError(t, err)
	require.NoError(t, q.Close())
	require.NoError(t, q.Unlink())
	_, err = os.Stat(namePath(name))
	assert.ErrorIs(t, err, fs.ErrNotExist)
	require.NoError(t, q.Unlink(), "a second unlink finds nothing to do")

	held, err := CreateQueue(name, WithCapacity(MinCapacity))
	require.NoError(t, err)
	require.NoError(t, held.Unlink(), "a holder unlinks under its own lock")
	_, err = os.Stat(namePath(name))
	assert.ErrorIs(t, err, fs.ErrNotExist)
	require.NoError(t, held.Close())
}

// TestSweepMakesNoNameFile sweeps a name whose owner removed it. A sweep that
// made the file, even for a moment, would show a name nobody holds.
func TestSweepMakesNoNameFile(t *testing.T) {
	name := uniqueName(t)
	_, err := lockExistingName(name)
	require.ErrorIs(t, err, fs.ErrNotExist)
	_, err = os.Stat(namePath(name))
	require.ErrorIs(t, err, fs.ErrNotExist, "the lock made the file of a name nobody holds")

	sweepName(name)
	_, err = os.Stat(namePath(name))
	require.ErrorIs(t, err, fs.ErrNotExist)

	held, err := lockName(name)
	require.NoError(t, err)
	_, err = lockExistingName(name)
	require.ErrorIs(t, err, ErrInUse)
	require.NoError(t, held.release())
	free, err := lockExistingName(name)
	require.NoError(t, err, "a name file with no holder is taken")
	require.NoError(t, free.release())
	require.NoError(t, removeName(name))
}

// abandonBuild leaves what a creator leaves when it dies between making its
// instance and publishing it: events and a segment. That abandonBuild is
// under an id that no file names.
func abandonBuild(t *testing.T, name string) {
	t.Helper()
	inc, err := newIncarnation()
	require.NoError(t, err)
	inst := instanceName(name, inc)
	for _, suffix := range []string{".ne", ".nf"} {
		e, err := CreateEvent(inst + suffix)
		require.NoError(t, err)
		require.NoError(t, e.Close())
	}
	seg, err := shm.Create(inst, RingSize(MinCapacity))
	require.NoError(t, err)
	require.NoError(t, seg.Close())
	t.Cleanup(func() { removeInstance(name, inc) })
}

func TestSweepRemovesAnInstanceItsCreatorNeverPublished(t *testing.T) {
	name := uniqueName(t)
	lock, err := lockName(name)
	require.NoError(t, err)
	t.Cleanup(func() { removeName(name) })
	abandonBuild(t, name)
	// A host whose events are sockets shows the name file and the segment. Another host shows both events too.
	before := filesOf(t, name)
	require.GreaterOrEqual(t, len(before), 2, "the name file and the segment")

	sweepDir(runtimeDir())
	assert.Equal(t, before, filesOf(t, name), "the sweep took the instance of a live creator")

	require.NoError(t, lock.release())
	sweepDir(runtimeDir())
	assert.Empty(t, filesOf(t, name))
}

// TestSweepFindsAnUnpublishedInstanceByItsSegment runs the events on sockets,
// as a Windows host does. The sweep then has only the segment to go by.
func TestSweepFindsAnUnpublishedInstanceByItsSegment(t *testing.T) {
	useSockEvents(t)
	name := uniqueName(t)
	lock, err := lockName(name)
	require.NoError(t, err)
	t.Cleanup(func() { removeName(name) })
	abandonBuild(t, name)
	// The files are counted while the lock is held.
	require.Len(t, filesOf(t, name), 2, "the name file and the segment")
	require.NoError(t, lock.release())

	sweepDir(runtimeDir())
	assert.Empty(t, filesOf(t, name))
}

// TestSweepReadsSegmentsOutsideTheRuntimeDir stands for a host that keeps a
// segment file in a directory of its own, as macOS does.
func TestSweepReadsSegmentsOutsideTheRuntimeDir(t *testing.T) {
	t.Serial()
	apart := t.TempDir()
	old := segmentDir
	segmentDir = func() string { return apart }
	t.Cleanup(func() { segmentDir = old })

	segment := segmentPrefix + "jobs.0123456789abcdef"
	require.NoError(t, os.WriteFile(filepath.Join(apart, segment), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(apart, "not-a-segment"), nil, 0o600))

	var names []string
	for _, entry := range segmentEntries(runtimeDir()) {
		names = append(names, entry.Name())
	}
	assert.Equal(t, []string{segment}, names)
	assert.Empty(t, segmentEntries(apart), "a sweep of another directory read the segments")
}

func TestSweepRemovesAnInstanceWithNoNameFile(t *testing.T) {
	name := uniqueName(t)
	abandonBuild(t, name)
	before := filesOf(t, name)
	require.NotEmpty(t, before)

	sweepDir(runtimeDir())
	_, err := os.Stat(namePath(name))
	assert.ErrorIs(t, err, fs.ErrNotExist, "the sweep made a name file")
	if sockHost() {
		// A socket event has a name that the sweep cannot read, and a segment alone can belong to another user of go-shm.
		assert.Equal(t, before, filesOf(t, name), "the sweep judged an instance by its segment alone")
		return
	}
	assert.Empty(t, filesOf(t, name))
}

// TestSweepLeavesAnEventOfThatShape makes one event under a name that reads
// as half of an instance. A caller may name an event so.
func TestSweepLeavesAnEventOfThatShape(t *testing.T) {
	name := uniqueName(t) + ".0123456789abcdef.ne"
	e, err := CreateEvent(name)
	require.NoError(t, err)
	t.Cleanup(func() {
		e.Close()
		e.Unlink()
	})
	sweepDir(runtimeDir())
	opened, err := OpenEvent(name)
	require.NoError(t, err, "the sweep removed an event that is no instance")
	require.NoError(t, opened.Close())
}

func TestSweepRemovesNameOfDeadCreator(t *testing.T) {
	name := uniqueName(t)
	consumer, _ := startPeer(t, "consumer", name)
	inc, err := readName(name)
	require.NoError(t, err)

	sweepName(name)
	_, err = readName(name)
	require.NoError(t, err, "the sweep removed a name its live holder has")

	kill(t, consumer)
	sweepDir(runtimeDir())

	_, err = readName(name)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	_, err = shm.Open(instanceName(name, inc))
	assert.Error(t, err, "the segment outlived the sweep")
	_, err = os.Stat(eventPath(instanceName(name, inc) + ".ne"))
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func TestUnlinkSegmentAcceptsAnInstanceAnotherProcessRemoved(t *testing.T) {
	inst := instanceName(uniqueName(t), "0123456789abcdef")
	created, err := shm.Create(inst, 4096)
	require.NoError(t, err)
	defer created.Close()
	opened, err := shm.Open(inst)
	require.NoError(t, err)
	defer opened.Close()

	require.NoError(t, unlinkSegment(created))
	require.NoError(t, unlinkSegment(opened), "the segment was already gone")
}

func TestSweepRemovesLifeSocketOfDeadProcess(t *testing.T) {
	live, liveID, _ := startIdent(t)
	dead := deadProcID(t)
	require.True(t, listed(t, lifePath(dead)), "a process leaves its life socket behind")

	sweepDir(lifeDir())
	assert.False(t, listed(t, lifePath(dead)))
	assert.True(t, listed(t, lifePath(liveID)), "the sweep removed the life socket of a live process")
	kill(t, live)
}

// listed reads the directory, because a stat of a socket fails with EIO on a Windows host.
func listed(t *testing.T, path string) bool {
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.Name() == filepath.Base(path) {
			return true
		}
	}
	return false
}
