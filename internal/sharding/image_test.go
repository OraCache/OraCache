package sharding

import (
	"bytes"
	"testing"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
)

func imageBytesOf(t *testing.T, image shardraft.SnapshotImage) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := image.WriteImage(t.Context(), &buf); err != nil {
		t.Fatal(err)
	}
	if n, err := image.Size(); err != nil || n != int64(buf.Len()) {
		t.Fatalf("image size %d (%v), wrote %d", n, err, buf.Len())
	}
	return buf.Bytes()
}

func TestImageFreezesExportAndOutbox(t *testing.T) {
	src, _, tr := testMachines(t)
	putEvent(t, src, keyIn(0), []byte("first"))
	step(t, src, tr, spb.Control_BEGIN, nil)
	putEvent(t, src, keyIn(0), []byte("second"))
	want, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	image := src.CaptureImage()
	acknowledge(t, src, keyIn(0), 1, 2)
	step(t, src, tr, spb.Control_RESUME, nil)
	putEvent(t, src, keyIn(0), []byte("late"))
	data := imageBytesOf(t, image)
	if !bytes.Equal(data, imageBytesOf(t, image)) {
		t.Fatal("snapshot not reusable")
	}
	dst, _, _ := testMachines(t)
	putEvent(t, dst, keyIn(0), []byte("old"))
	read, err := dst.ReadImage(t.Context(), bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if string(dst.data.Peek(keyIn(0), 0).Version.Data) != "old" {
		t.Fatal("read modified live state")
	}
	if err := dst.RestoreImage(read); err != nil {
		t.Fatal(err)
	}
	if got, err := dst.Checkpoint(); err != nil || !bytes.Equal(got, want) || dst.pendingCount.Load() != 2 {
		t.Fatal("restored export differs from capture", err)
	}
}

func TestStreamReleasePreservesStoreIdentity(t *testing.T) {
	m, _ := stagedImport(t, 2, 6000)
	old := m.data
	data := imageBytesOf(t, m.CaptureImage())
	m.ReleaseForRestore()
	if m.data != old || m.staging != nil || old.Peek(keyIn(90), 0).Status != store.GetMiss {
		t.Fatal("old state retained")
	}
	img, err := m.ReadImage(t.Context(), bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if err = m.RestoreImage(img); err != nil || len(old.ImportVictims()) != 1 {
		t.Fatal("lost reservation", err)
	}
}

func TestInlineImagePreservesReadyImport(t *testing.T) {
	dst, tr := stagedImport(t, 2, 6000)
	image := dst.CaptureImage()
	step(t, dst, tr, spb.Control_DISCARD, nil)
	data := imageBytesOf(t, image)
	if bytes.Count(data, []byte("ORACARN4")) != 2 {
		t.Fatal("live and staged Stores must both stream arena images")
	}
	if err := dst.Restore(data); err != nil {
		t.Fatal(err)
	}
	if len(dst.data.ImportVictims()) != 1 {
		t.Fatal("lost import reservation")
	}
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	if dst.data.Peek(keyIn(0), 0).Status != store.GetHit || dst.data.Peek(keyIn(90), 0).Status != store.GetMiss || dst.pendingCount.Load() != 1 {
		t.Fatal("activation failed to evict and publish")
	}
}

func TestReadImageRejectsInvalidMetadata(t *testing.T) {
	src, _, _ := testMachines(t)
	putEvent(t, src, keyIn(0), []byte("value"))
	for name, corrupt := range map[string]func(*spb.Checkpoint){
		"topology": func(p *spb.Checkpoint) { p.GroupId = "other" },
		"stream":   func(p *spb.Checkpoint) { p.Buckets[0].Image.Stream.Sequence = 0 },
		"transfer": func(p *spb.Checkpoint) { p.Ready = true },
	} {
		t.Run(name, func(t *testing.T) {
			img := src.CaptureImage().(*stateImage)
			corrupt(img.meta)
			data := imageBytesOf(t, img)
			if _, err := src.ReadImage(t.Context(), bytes.NewReader(data), int64(len(data))); err == nil {
				t.Fatal("ReadImage accepted invalid metadata")
			}
		})
	}
}

func TestImageRejectionIsAtomic(t *testing.T) {
	src, dst := streamPair(t, store.Config{}, 2)
	putEvent(t, src, "a", []byte("value"))
	data := imageBytesOf(t, src.CaptureImage())
	if err := dst.Restore(data); err == nil {
		t.Fatal("accepted different topology")
	}
	putEvent(t, src, "b", []byte("later"))
	before, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{data[:8], data[:len(data)-1], append(bytes.Clone(data), 1), append([]byte("XXXXXXXX"), data[8:]...)} {
		if err := src.Restore(bad); err == nil {
			t.Fatal("accepted corrupt image")
		}
		if got, err := src.Checkpoint(); err != nil || !bytes.Equal(got, before) || src.pendingCount.Load() != 2 {
			t.Fatal("rejected image changed live state", err)
		}
	}
}
