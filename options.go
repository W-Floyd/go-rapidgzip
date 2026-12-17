package gzip

import (
	"compress/flate"
	"runtime"
)

// Compression-level constants copied from compress/flate, matching
// compress/gzip, so callers need not import flate.
const (
	NoCompression      = flate.NoCompression
	BestSpeed          = flate.BestSpeed
	BestCompression    = flate.BestCompression
	DefaultCompression = flate.DefaultCompression
	HuffmanOnly        = flate.HuffmanOnly
)

// Checkpoint is a confirmed DEFLATE block boundary emitted while decoding.
// Window holds up to WindowSize uncompressed bytes immediately preceding
// Uncompressed (nil for the first block of a stream/member); the slice is
// owned by the receiver.
type Checkpoint struct {
	CompressedBit int64
	Uncompressed  int64
	Window        []byte
}

// LiveCheckpoint is called synchronously as each decoded block boundary is
// confirmed. It runs on the consumer goroutine and must not call Read on the
// same Reader.
type LiveCheckpoint func(Checkpoint)

// Options configures a Reader, index build, or random-access decode.
type Options struct {
	// Workers is the number of parallel decompression goroutines. 0 selects
	// runtime.GOMAXPROCS(0); 1 forces the sequential path.
	Workers int
	// ChunkSize is the target number of decompressed bytes decoded per
	// speculative chunk. 0 selects an automatic target on the parallel
	// seekable path; a positive value overrides it. Default 0 (auto).
	ChunkSize int
	// MaxChunkRatio bounds decompressed chunk size as a multiple of ChunkSize
	// to guard against decompression bombs. Default 20.
	MaxChunkRatio int
	// ReadAhead is the maximum number of chunks prefetched ahead of the
	// consumer. Default 2*Workers (minimum 2).
	ReadAhead int
	// WindowSize is the LZ77 window in bytes. Must be 32768; larger values
	// are accepted for format compatibility but deflate cannot need more.
	WindowSize int
	// IndexSpacing is the uncompressed distance between generated index
	// checkpoints. Default 1 MiB.
	IndexSpacing int
	// CacheSize is the maximum number of bytes kept in the random-access
	// decoded-chunk cache. Default 64 MiB.
	CacheSize int
	// VerifyCRC controls gzip CRC32/ISIZE verification. Default true.
	VerifyCRC bool
	// Multistream enables concatenated gzip member support. Default true.
	Multistream bool
	// Index is an optional preloaded index attached at open.
	Index *Index
	// KeepIndex records confirmed checkpoints while decoding so they can be
	// exported with Reader.Index.
	KeepIndex bool
	// SparseWindows stores index windows compressed (and, when marker usage
	// is known, sparsely) instead of dense 32 KiB arrays. Default false for
	// byte-compatibility with indexed_gzip.
	SparseWindows bool
	// LiveCheckpoints, when non-nil, is called for every confirmed deflate
	// block boundary as decoding progresses.
	LiveCheckpoints LiveCheckpoint

	// raw marks a reader over a bare DEFLATE stream (no gzip framing).
	raw bool
}

// DefaultOptions returns the options used by NewReader.
func DefaultOptions() Options {
	return Options{
		Workers:       runtime.GOMAXPROCS(0),
		ChunkSize:     0,
		MaxChunkRatio: 20,
		ReadAhead:     0,
		WindowSize:    1 << 15,
		IndexSpacing:  1 << 20,
		CacheSize:     64 << 20,
		VerifyCRC:     true,
		Multistream:   true,
	}
}

// newOptions returns DefaultOptions with opts applied in order.
func newOptions(opts []Option) Options {
	cfg := DefaultOptions()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	return cfg
}

func (o Options) windowSize() int {
	if o.WindowSize <= 0 {
		return maxMatchOffset
	}
	return o.WindowSize
}

func (o Options) indexSpacing() int {
	if o.IndexSpacing <= 0 {
		return 1 << 20
	}
	return o.IndexSpacing
}

// emptyIndex returns an index with o's geometry, to be filled while decoding.
func (o Options) emptyIndex(compressedSize int64) *Index {
	return &Index{
		CompressedSize: max(compressedSize, 0),
		Spacing:        o.indexSpacing(),
		WindowSize:     o.windowSize(),
		SparseWindows:  o.SparseWindows,
	}
}

// captureIndex returns the index to fill while reading when KeepIndex is set,
// or nil.
func (o Options) captureIndex(compressedSize int64) *Index {
	if !o.KeepIndex {
		return nil
	}
	return o.emptyIndex(compressedSize)
}

// Option is a functional option for Reader/Index construction.
type Option func(*Options)

func WithWorkers(n int) Option       { return func(o *Options) { o.Workers = n } }
func WithChunkSize(n int) Option     { return func(o *Options) { o.ChunkSize = n } }
func WithMaxChunkRatio(n int) Option { return func(o *Options) { o.MaxChunkRatio = n } }
func WithReadAhead(n int) Option     { return func(o *Options) { o.ReadAhead = n } }
func WithWindowSize(n int) Option    { return func(o *Options) { o.WindowSize = n } }
func WithIndexSpacing(n int) Option  { return func(o *Options) { o.IndexSpacing = n } }
func WithCacheSize(n int) Option     { return func(o *Options) { o.CacheSize = n } }
func WithVerifyCRC(v bool) Option    { return func(o *Options) { o.VerifyCRC = v } }
func WithMultistream(v bool) Option  { return func(o *Options) { o.Multistream = v } }
func WithIndex(ix *Index) Option     { return func(o *Options) { o.Index = ix } }
func WithKeepIndex(v bool) Option    { return func(o *Options) { o.KeepIndex = v } }
func WithSparseWindows(v bool) Option {
	return func(o *Options) { o.SparseWindows = v }
}
func WithLiveCheckpoints(fn LiveCheckpoint) Option {
	return func(o *Options) { o.LiveCheckpoints = fn }
}
