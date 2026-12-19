package webdav

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
)

// Metadata is a typedef for a string to string map to hold metadata
type Metadata map[string]string

// Upload is a struct containing the file status during upload
type Upload struct {
	stream io.ReadSeeker
	size   int64
	offset int64

	Fingerprint string
	Metadata    Metadata
}

// Updates the Upload information based on offset.
func (u *Upload) updateProgress(offset int64) {
	u.offset = offset
}

// Finished returns whether this upload is finished or not.
func (u *Upload) Finished() bool {
	return u.offset >= u.size
}

// Progress returns the progress in a percentage.
func (u *Upload) Progress() int64 {
	return (u.offset * 100) / u.size
}

// Offset returns the current upload offset.
func (u *Upload) Offset() int64 {
	return u.offset
}

// Size returns the size of the upload body.
func (u *Upload) Size() int64 {
	return u.size
}

// EncodedMetadata encodes the upload metadata.
func (u *Upload) EncodedMetadata() string {
	var encoded []string

	for k, v := range u.Metadata {
		encoded = append(encoded, fmt.Sprintf("%s %s", k, b64encode(v)))
	}

	return strings.Join(encoded, ",")
}

func b64encode(s string) string {
	return base64.StdEncoding.EncodeToString([]byte(s))
}

// chunkWindow is an io.ReadSeeker over a reader which can't seek. It keeps
// only the data of the last Read from the underlying reader, so the uploader
// can seek back within the chunk it sent last without holding the whole
// stream in memory.
type chunkWindow struct {
	in    io.Reader
	buf   []byte // data of the last read from in
	start int64  // offset of buf[0] in the stream
	pos   int64  // current read position in the stream
}

// Seek sets the read position. Only io.SeekStart is supported, and the
// offset must lie within the buffered data or at its end.
func (c *chunkWindow) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekStart {
		return c.pos, errors.New("tus: only io.SeekStart is supported")
	}
	if offset < c.start || offset > c.start+int64(len(c.buf)) {
		return c.pos, fmt.Errorf("tus: can't seek to %d, only %d-%d is buffered", offset, c.start, c.start+int64(len(c.buf)))
	}
	c.pos = offset
	return offset, nil
}

// Read reads from the buffered data. At its end, it replaces the buffer
// with the next len(p) bytes of the underlying reader.
func (c *chunkWindow) Read(p []byte) (int, error) {
	if end := c.start + int64(len(c.buf)); c.pos == end {
		if cap(c.buf) < len(p) {
			c.buf = make([]byte, len(p))
		}
		n, err := io.ReadFull(c.in, c.buf[:len(p)])
		c.start, c.buf = end, c.buf[:n]
		if n == 0 {
			if err == io.ErrUnexpectedEOF {
				err = io.EOF
			}
			return 0, err
		}
		if err != nil && err != io.ErrUnexpectedEOF {
			return 0, err
		}
	}
	n := copy(p, c.buf[c.pos-c.start:])
	c.pos += int64(n)
	return n, nil
}

// NewUpload creates a new upload from an io.Reader.
func NewUpload(reader io.Reader, size int64, metadata Metadata, fingerprint string) (*Upload, error) {
	stream, ok := reader.(io.ReadSeeker)
	if !ok {
		stream = &chunkWindow{in: reader}
	}

	if metadata == nil {
		metadata = make(Metadata)
	}

	return &Upload{
		stream: stream,
		size:   size,

		Fingerprint: fingerprint,
		Metadata:    metadata,
	}, nil
}
