package store

import (
	"context"
	"fmt"
	"io"
	"testing"
)

// BenchmarkCaptureImage isolates the owner-side cost of CaptureImage, which
// holds Store.mu. It should stay flat as keys grow.
func BenchmarkCaptureImage(b *testing.B) {
	for _, keys := range []int{1000, 100000, 1000000} {
		b.Run(fmt.Sprintf("%dkeys", keys), func(b *testing.B) {
			s, err := New(Config{MaxBytes: 1 << 40})
			if err != nil {
				b.Fatal(err)
			}
			v := make([]byte, 16)
			for i := range keys {
				if _, err := s.Put(fmt.Sprint(i), v, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				s.CaptureImage()
			}
		})
	}
}

// The synchronous baseline spends this entire operation under Store.mu.
// The optional capture benchmark isolates the critical section in newer builds.
func BenchmarkCheckpointBoundary(b *testing.B) {
	for _, load := range []struct{ keys, size int }{{2048, 10240}, {6144, 10240}, {100000, 16}} {
		b.Run(fmt.Sprintf("%dx%d", load.keys, load.size), func(b *testing.B) {
			s, err := New(Config{})
			if err != nil {
				b.Fatal(err)
			}
			v := make([]byte, load.size)
			for i := range load.keys {
				if _, err := s.Put(fmt.Sprint(i), v, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.Run("full", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := s.Checkpoint(); err != nil {
						b.Fatal(err)
					}
				}
			})
			if c, ok := any(s).(interface {
				CaptureCheckpoint() func(context.Context, io.Writer) error
			}); ok {
				b.Run("capture", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						c.CaptureCheckpoint()
					}
				})
			}
		})
	}
}
