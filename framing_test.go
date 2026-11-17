package paywire_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	wire "github.com/UkejeJoseph/paywire-go"
)

func TestFramesSurviveFragmentedReadsAndShortWrites(t *testing.T) {
	f, err := wire.NewFramer(1024)
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	for _, s := range []string{"one", "two"} {
		if err := f.Write(&shortWriter{&b}, []byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"one", "two"} {
		got, err := f.Read(&shortReader{&b})
		if err != nil || string(got) != want {
			t.Fatalf("%q %v", got, err)
		}
	}
}

type shortWriter struct{ w io.Writer }

func (w *shortWriter) Write(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return w.w.Write(p)
}

type shortReader struct{ r io.Reader }

func (r *shortReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.r.Read(p)
}

func TestRejectsLengthBeforeAllocatingOrReadingPayload(t *testing.T) {
	f, _ := wire.NewFramer(1024)
	for _, n := range []uint32{0, 1025, ^uint32(0)} {
		var p [4]byte
		binary.BigEndian.PutUint32(p[:], n)
		if _, err := f.Read(bytes.NewReader(p[:])); !errors.Is(err, wire.ErrFrameSize) {
			t.Fatalf("%d: %v", n, err)
		}
	}
	if err := f.Write(&bytes.Buffer{}, make([]byte, 1025)); !errors.Is(err, wire.ErrFrameSize) {
		t.Fatal(err)
	}
	if _, err := wire.NewFramer(0); !errors.Is(err, wire.ErrFrameSize) {
		t.Fatal(err)
	}
	var zero wire.Framer
	if _, err := zero.Read(bytes.NewReader([]byte{})); !errors.Is(err, wire.ErrFrameSize) {
		t.Fatal(err)
	}
}

type stalledWriter struct{}

func (stalledWriter) Write([]byte) (int, error) { return 0, nil }
func TestTruncationAndStalledWriter(t *testing.T) {
	f, _ := wire.NewFramer(1024)
	if _, err := f.Read(bytes.NewReader([]byte{0, 0, 0, 3, 1})); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if err := f.Write(stalledWriter{}, []byte("x")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
}

func FuzzReadFrame(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 0})
	f.Add([]byte{255, 255, 255, 255})
	framer, _ := wire.NewFramer(4096)
	f.Fuzz(func(t *testing.T, raw []byte) {
		body, err := framer.Read(bytes.NewReader(raw))
		if err == nil && (len(body) == 0 || len(body) > 4096) {
			t.Fatal("invalid frame accepted")
		}
	})
}
