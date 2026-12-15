package shardraft

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"testing/iotest"
)

func bodyOf(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + 1)
	}
	return b
}

func TestReadRaftBody(t *testing.T) {
	const limit = 1 << 20
	for _, tc := range []struct {
		name    string
		body    []byte
		reader  func([]byte) io.Reader
		length  int64
		limit   int64
		wantErr bool
	}{
		{name: "valid", body: bodyOf(5000), length: 5000, limit: limit},
		{name: "valid one byte", body: bodyOf(1), length: 1, limit: limit},
		{name: "valid at exact cap", body: bodyOf(maxExactBodyBytes), length: maxExactBodyBytes, limit: limit},
		{name: "valid one byte reader", body: bodyOf(300), length: 300, limit: limit, reader: func(b []byte) io.Reader { return iotest.OneByteReader(bytes.NewReader(b)) }},
		{name: "valid data with EOF", body: bodyOf(300), length: 300, limit: limit, reader: func(b []byte) io.Reader { return iotest.DataErrReader(bytes.NewReader(b)) }},
		{name: "truncated", body: bodyOf(100), length: 200, limit: limit, wantErr: true},
		{name: "empty but declared", body: nil, length: 10, limit: limit, wantErr: true},
		{name: "excess bytes kept", body: bodyOf(300), length: 200, limit: limit},
		{name: "unknown length", body: bodyOf(5000), length: -1, limit: limit},
		{name: "zero length", body: bodyOf(5000), length: 0, limit: limit},
		{name: "above exact cap uses ReadAll", body: bodyOf(maxExactBodyBytes + 1), length: maxExactBodyBytes + 1, limit: limit},
		{name: "declared above limit, body within", body: bodyOf(100), length: 5000, limit: 1000},
		{name: "declared and actual above limit", body: bodyOf(2000), length: 2000, limit: 1000, wantErr: true},
		{name: "unknown length above limit", body: bodyOf(2000), length: -1, limit: 1000, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var src io.Reader = bytes.NewReader(tc.body)
			if tc.reader != nil {
				src = tc.reader(tc.body)
			}
			// As in the handler, the body is bounded by the limit.
			body := http.MaxBytesReader(httptest.NewRecorder(), io.NopCloser(src), tc.limit)
			got, err := readRaftBody(body, tc.length, tc.limit)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want error, got %d bytes", len(got))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, tc.body) {
				t.Fatalf("got %d bytes, want %d", len(got), len(tc.body))
			}
		})
	}
}

// A hostile Content-Length must not drive a large up-front allocation.
func TestReadRaftBodyDoesNotTrustHugeLength(t *testing.T) {
	body := http.MaxBytesReader(httptest.NewRecorder(), io.NopCloser(bytes.NewReader(bodyOf(10))), DefaultMaxWireBytes)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err := readRaftBody(body, DefaultMaxWireBytes, DefaultMaxWireBytes)
	runtime.ReadMemStats(&after)
	if err != nil || len(got) != 10 {
		t.Fatalf("got %d bytes, err %v", len(got), err)
	}
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 1<<20 {
		t.Fatalf("allocated %d bytes for a 10 byte body with a 2 GiB declared length", grown)
	}
}

func TestRaftHandlerBodyErrors(t *testing.T) {
	cfg := Config{GroupID: "g", MaxWireBytes: wireOverhead + 1024}
	n := &Instance{cfg: cfg}
	for _, tc := range []struct {
		name   string
		body   []byte
		length int64
		want   int
	}{
		{"truncated", bodyOf(10), 100, http.StatusRequestEntityTooLarge},
		{"too large", bodyOf(int(cfg.MaxWireBytes) + 1), cfg.MaxWireBytes + 1, http.StatusRequestEntityTooLarge},
		{"too large unknown length", bodyOf(int(cfg.MaxWireBytes) + 1), -1, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/raft", bytes.NewReader(tc.body))
			r.ContentLength = tc.length
			w := httptest.NewRecorder()
			n.RaftHandler().ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.want, w.Body)
			}
		})
	}
}

func BenchmarkReadRaftBody(b *testing.B) {
	data := bodyOf(4096)
	for _, mode := range []struct {
		name   string
		length int64
	}{{"known-length", int64(len(data))}, {"unknown-length", -1}} {
		b.Run(mode.name, func(b *testing.B) {
			rd := bytes.NewReader(data)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				rd.Reset(data)
				if _, err := readRaftBody(rd, mode.length, DefaultMaxWireBytes); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
