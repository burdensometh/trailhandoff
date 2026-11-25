package device

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

const frameBufferSize = 64 << 10

type frameReader struct {
	source *bufio.Reader
	offset int64
}

func frames(source io.Reader) *frameReader {
	return &frameReader{source: bufio.NewReaderSize(source, frameBufferSize)}
}

// Each caller consumes the frame before requesting the next one. The fast path
// can return storage owned by the buffered reader.
func (r *frameReader) next() ([]byte, error) {
	data, err := r.source.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		r.offset += int64(len(data))
		return data, err
	}
	expanded := append([]byte(nil), data...)
	for {
		chunk, err := r.source.ReadSlice('\n')
		if len(expanded)+len(chunk) >= maxFrame {
			return nil, fmt.Errorf("frame exceeds %d bytes", maxFrame)
		}
		expanded = append(expanded, chunk...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			r.offset += int64(len(expanded))
			return expanded, err
		}
	}
}
