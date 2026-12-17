package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"errors"
	"testing"
)

func TestInvalidOptionsRejected(t *testing.T) {
	comp := gz(t, []byte("hello"), stdgzip.DefaultCompression)
	for _, opt := range []Option{
		WithWorkers(-1),
		WithChunkSize(-1),
		WithMaxChunkRatio(-1),
		WithReadAhead(-1),
		WithWindowSize(-1),
		WithWindowSize(1024),
		WithIndexSpacing(-1),
		WithCacheSize(-1),
	} {
		open := map[string]func() error{
			"NewReaderWithOptions": func() error { _, err := NewReaderWithOptions(bytes.NewReader(comp), opt); return err },
			"NewReaderAt":          func() error { _, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), opt); return err },
			"NewRawReader":         func() error { _, err := NewRawReader(bytes.NewReader(comp), opt); return err },
			"BuildIndex":           func() error { _, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), opt); return err },
			"BuildIndexReader":     func() error { _, err := BuildIndexReader(bytes.NewReader(comp), opt); return err },
		}
		cfg := defaultOptions()
		opt(&cfg)
		for name, f := range open {
			if err := f(); !errors.Is(err, ErrInvalidOptions) {
				t.Errorf("%s with %+v: err = %v, want ErrInvalidOptions", name, cfg, err)
			}
		}
	}
}
