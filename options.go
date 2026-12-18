package gzip

import (
	"compress/flate"
	"fmt"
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
// Uncompressed: nil for the first block of a stream or member, or with
// WithLiveCheckpointWindows(false). The slice is owned by the receiver.
type Checkpoint struct {
	CompressedBit int64
	Uncompressed  int64
	Window        []byte
}

// LiveCheckpoint is called synchronously as each decoded block boundary is
// confirmed. It runs on the consumer goroutine and must not call Read on the
// same Reader.
type LiveCheckpoint func(Checkpoint)

// options configures a Reader, index build, or random-access decode. Zero
// values mean "default"; newOptions resolves them.
type options struct {
	Workers         int
	ChunkSize       int // 0 = auto-tuned on the parallel seekable path
	MaxChunkRatio   int
	ReadAhead       int // 0 = max(2*Workers, 2)
	WindowSize      int
	IndexSpacing    int
	CacheSize       int
	VerifyCRC       bool
	Multistream     bool
	Index           *Index
	KeepIndex       bool
	SparseWindows   bool
	LiveCheckpoints LiveCheckpoint
	LiveBlocks      LiveBlock
	UnsafeDecode    bool
	// LiveCheckpointWindows fills Checkpoint.Window. Default true.
	LiveCheckpointWindows bool

	// raw marks a reader over a bare DEFLATE stream (no gzip framing).
	raw bool
}

func defaultOptions() options {
	return options{
		Workers:       runtime.GOMAXPROCS(0),
		MaxChunkRatio: 20,
		WindowSize:    maxMatchOffset,
		IndexSpacing:  1 << 20,
		CacheSize:     64 << 20,
		VerifyCRC:     true,
		Multistream:   true,

		LiveCheckpointWindows: true,
	}
}

// newOptions applies opts over the defaults, rejects invalid values with
// ErrInvalidOptions, and resolves zero values to their defaults.
func newOptions(opts []Option) (options, error) {
	cfg := defaultOptions()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	for _, f := range []struct {
		name string
		v    int
	}{
		{"Workers", cfg.Workers},
		{"ChunkSize", cfg.ChunkSize},
		{"MaxChunkRatio", cfg.MaxChunkRatio},
		{"ReadAhead", cfg.ReadAhead},
		{"WindowSize", cfg.WindowSize},
		{"IndexSpacing", cfg.IndexSpacing},
		{"CacheSize", cfg.CacheSize},
	} {
		if f.v < 0 {
			return options{}, fmt.Errorf("%w: %s %d < 0", ErrInvalidOptions, f.name, f.v)
		}
	}
	if cfg.WindowSize != 0 && cfg.WindowSize < maxMatchOffset {
		return options{}, fmt.Errorf("%w: WindowSize %d < %d", ErrInvalidOptions, cfg.WindowSize, maxMatchOffset)
	}
	def := defaultOptions()
	if cfg.Workers == 0 {
		cfg.Workers = def.Workers
	}
	if cfg.MaxChunkRatio == 0 {
		cfg.MaxChunkRatio = def.MaxChunkRatio
	}
	if cfg.WindowSize == 0 {
		cfg.WindowSize = def.WindowSize
	}
	if cfg.IndexSpacing == 0 {
		cfg.IndexSpacing = def.IndexSpacing
	}
	if cfg.CacheSize == 0 {
		cfg.CacheSize = def.CacheSize
	}
	if cfg.ReadAhead == 0 {
		cfg.ReadAhead = max(2*cfg.Workers, 2)
	}
	return cfg, nil
}

// emptyIndex returns an index with o's geometry, to be filled while decoding.
func (o options) emptyIndex(compressedSize int64) *Index {
	return &Index{
		CompressedSize: max(compressedSize, 0),
		Spacing:        o.IndexSpacing,
		WindowSize:     o.WindowSize,
		SparseWindows:  o.SparseWindows,
	}
}

// captureIndex returns the index to fill while reading when KeepIndex is set,
// or nil.
func (o options) captureIndex(compressedSize int64) *Index {
	if !o.KeepIndex {
		return nil
	}
	return o.emptyIndex(compressedSize)
}

// Option configures a Reader, index build, or random-access decode.
type Option func(*options)

// WithWorkers sets the number of parallel decompression goroutines. 0
// selects runtime.GOMAXPROCS(0); 1 forces the sequential path.
func WithWorkers(n int) Option { return func(o *options) { o.Workers = n } }

// WithChunkSize sets the target size of each speculative chunk in
// decompressed bytes (not compressed bytes, unlike rapidgzip's chunk size).
// 0, the default, auto-tunes it on the parallel seekable path; non-seekable
// input uses 1 MiB.
func WithChunkSize(n int) Option { return func(o *options) { o.ChunkSize = n } }

// WithMaxChunkRatio bounds decompressed chunk size as a multiple of the
// chunk size, guarding against decompression bombs. Default 20.
func WithMaxChunkRatio(n int) Option { return func(o *options) { o.MaxChunkRatio = n } }

// WithReadAhead sets the maximum number of chunks prefetched ahead of the
// consumer, which bounds the decoded data held for a slow consumer. Default
// 2*workers (minimum 2); below the worker count, workers sit idle.
func WithReadAhead(n int) Option { return func(o *options) { o.ReadAhead = n } }

// WithWindowSize sets the LZ77 window in bytes recorded in index
// checkpoints. Default and minimum 32768; larger values are accepted for
// GZIDX compatibility but deflate cannot reference more.
func WithWindowSize(n int) Option { return func(o *options) { o.WindowSize = n } }

// WithIndexSpacing sets the uncompressed distance between generated index
// checkpoints. Default 1 MiB.
func WithIndexSpacing(n int) Option { return func(o *options) { o.IndexSpacing = n } }

// WithCacheSize sets the maximum bytes kept in the random-access
// decoded-chunk cache. Default 64 MiB.
func WithCacheSize(n int) Option { return func(o *options) { o.CacheSize = n } }

// WithVerifyCRC controls gzip CRC32/ISIZE verification. Default true.
func WithVerifyCRC(v bool) Option { return func(o *options) { o.VerifyCRC = v } }

// WithMultistream controls concatenated gzip member support. Default true.
func WithMultistream(v bool) Option { return func(o *options) { o.Multistream = v } }

// WithIndex attaches a preloaded index at open.
func WithIndex(ix *Index) Option { return func(o *options) { o.Index = ix } }

// WithKeepIndex records checkpoints while decoding so they can be exported
// with Reader.Index.
func WithKeepIndex(v bool) Option { return func(o *options) { o.KeepIndex = v } }

// WithSparseWindows stores each index window as only the bytes a decode from
// its point reads, when that is smaller than the dense 32 KiB. Default false,
// for byte-compatibility with indexed_gzip. The usage is computed from the
// compressed stream, so an index kept while reading (WithKeepIndex) needs an
// io.ReaderAt source; the bytes depend on the stream alone, never on workers
// or chunking.
func WithSparseWindows(v bool) Option { return func(o *options) { o.SparseWindows = v } }

// WithLiveCheckpoints calls fn for every confirmed deflate block boundary as
// decoding progresses, in stream order, on every decode path. fn runs during
// a Read, ReadBuffer or WriteTo call, never ahead of the plain text:
// Checkpoint.Uncompressed is at most the bytes the Reader has returned,
// counting those of the call fn runs in. It may run in a later call than the
// one that returned the boundary's last byte.
func WithLiveCheckpoints(fn LiveCheckpoint) Option {
	return func(o *options) { o.LiveCheckpoints = fn }
}

// LiveBlock receives a block of the stream with its plain text: see
// WithLiveBlocks.
type LiveBlock func(b *Block, plain []byte) error

// WithLiveBlocks calls fn with every block of a raw stream from
// NewRawReaderAt, in order, as ParseBlocks gives them: header bits, stored
// fields and tokens, end-of-block last. The workers record them as they
// decode, so a caller wanting both the plain text and the blocks decodes
// once. b and plain are valid only during the call, which runs on the
// consumer goroutine, before Read returns the block's last byte; an error
// from fn fails the Read. The decode always takes the parallel path, even
// with one worker. The bits after the final block are not reported.
func WithLiveBlocks(fn LiveBlock) Option {
	return func(o *options) { o.LiveBlocks = fn }
}

// WithUnsafeDecode makes the inner decode loops skip Go's bounds checks,
// for roughly 5-10% more throughput. Those loops keep every access in range
// for any input, corrupt or not, so this does not depend on trusting the
// input: it gives up the runtime's guard against a decoder bug, which would
// then corrupt memory instead of panicking. Default false.
func WithUnsafeDecode(v bool) Option { return func(o *options) { o.UnsafeDecode = v } }

// WithLiveCheckpointWindows controls whether live checkpoints carry the
// preceding window. Default true. Turning it off saves a copy of up to
// 32 KiB per checkpoint for callers that keep their own decoded output.
func WithLiveCheckpointWindows(v bool) Option {
	return func(o *options) { o.LiveCheckpointWindows = v }
}
