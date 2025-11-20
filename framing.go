// Package paywire provides bounded binary framing and request/response
// correlation for persistent TCP connections. It makes no payment decisions.
package paywire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const DefaultMaxFrameSize uint32 = 1 << 20
const MaxSupportedFrameSize uint32 = 64 << 20

var ErrFrameSize = errors.New("frame size outside configured bounds")

// Framer uses a four-byte, unsigned, big-endian body length. The bound is
// checked before allocating payload memory. Use NewFramer before reading.
// Callers must serialize writes to a shared stream and apply socket deadlines.
type Framer struct{ max uint32 }

func NewFramer(max uint32) (*Framer, error) {
	if max == 0 || max > MaxSupportedFrameSize {
		return nil, ErrFrameSize
	}
	return &Framer{max: max}, nil
}
func (f *Framer) Read(reader io.Reader) ([]byte, error) {
	if f == nil || f.max == 0 {
		return nil, ErrFrameSize
	}
	var header [4]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > f.max {
		return nil, fmt.Errorf("%w: %d", ErrFrameSize, size)
	}
	body := make([]byte, int(size))
	_, err := io.ReadFull(reader, body)
	return body, err
}
func (f *Framer) Write(writer io.Writer, body []byte) error {
	if f == nil || f.max == 0 || len(body) == 0 || uint64(len(body)) > uint64(f.max) {
		return ErrFrameSize
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(body)))
	for _, part := range [][]byte{header[:], body} {
		for len(part) > 0 {
			n, err := writer.Write(part)
			if err != nil {
				return err
			}
			if n <= 0 || n > len(part) {
				return io.ErrShortWrite
			}
			part = part[n:]
		}
	}
	return nil
}
