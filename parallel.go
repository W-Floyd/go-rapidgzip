package gzip

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"sync"
	"sync/atomic"
)

// parTask is one unit of speculative work: locate a deflate block start near
// the given compressed grid line and decode until the block boundary after
// the next grid line (or a final block).
type parTask struct {
	grid        int
	gen         int64
	done        chan struct{}
	exact       bool  // start is exact (member deflate start)
	startBit    int64 // exact start bit when exact is set
	searchBit   int64 // grid line to begin candidate search (inclusive)
	searchLimit int64 // grid line to end candidate search (exclusive)
	stopBit     int64 // decode until block boundary >= stopBit (0 = none)
	targetOut   int   // stop at first block boundary with at least this many bytes
	hintTarget  int   // resolved chunk target for output buffer sizing
	cancelled   atomic.Bool
	ch          *chunk
}

// parDecoder orchestrates speculative parallel deflate decoding for a gzip
// stream accessed via io.ReaderAt. Workers decode chunks independently using
// marker symbols; next() resolves them in stream order.
type parDecoder struct {
	ra   io.ReaderAt
	size int64 // absolute end offset (exclusive)
	opts Options

	workers   int
	initStep  int64   // initial compressed grid spacing in bytes
	compStep  int64   // current compressed grid spacing in bytes
	gridPos   []int64 // absolute bit position of each grid line
	ratioInit bool
	maxOut    int
	verifyCRC bool
	ms        bool
	spacing   int64
	ws        int
	histMax   int
	readAhead int

	keepIndex      bool
	markMode       MarkMode
	ix             *Index
	lastPoint      int64
	needFirst      bool
	liveCheckpoint LiveCheckpoint
	liveLastBit    int64
	liveLastUnc    int64

	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	chCh          chan *parTask
	closed        bool
	serialScratch decodeScratch

	finished     bool
	fatal        error
	inMember     bool
	curHeader    Header
	onHeader     func(Header)
	deflateBit   int64
	memberStart  int64 // absolute uncompressed offset of current member
	curBit       int64
	curUnc       int64
	hist         []byte
	prevOut      []byte // last returned output buffer, recycled on the next resolve
	memberCrc    uint32
	memberSize   uint32
	curGrid      int
	nextSched    int
	gen          int64
	pendingTasks map[int]*parTask

	bgzf      bool
	blocks    []bgzfBlock
	autoChunk bool
	raw       bool
}

const (
	autoChunkMin   = 256 << 10
	autoChunkMax   = 4 << 20
	autoChunkProbe = 512 << 10
)

// resolveAutoChunk returns the target uncompressed bytes per chunk for an
// auto-tuned decoder. target <= 0 seeds from workers; ratio is the observed
// compressed bytes per uncompressed byte; estUnc is the estimated
// uncompressed stream size, or -1 when unknown.
func resolveAutoChunk(workers int, estUnc int64, target int, ratio float64, ratioKnown bool) int {
	if target <= 0 {
		target = (32 << 20) / max(workers, 1)
		if target < 512<<10 {
			target = 512 << 10
		}
		if target > autoChunkMax {
			target = autoChunkMax
		}
	}
	if ratioKnown && ratio >= 0.85 && target > 1<<20 {
		target = 1 << 20
	}
	if estUnc >= 0 {
		limit := int(estUnc / int64(max(4*workers, 1)))
		if limit < autoChunkMin {
			limit = autoChunkMin
		}
		if target > limit {
			target = limit
		}
	}
	if target < autoChunkMin {
		target = autoChunkMin
	}
	if target > autoChunkMax {
		target = autoChunkMax
	}
	return target
}

// markModeFor selects what block marks the decoder needs to keep for the
// given options and attached index.
func markModeFor(opts Options, ix *Index) MarkMode {
	if opts.KeepIndex && ix != nil {
		return MarksIndex
	}
	if opts.LiveCheckpoints != nil {
		return MarksLive
	}
	return MarksNone
}

func newParDecoder(ra io.ReaderAt, base, end int64, opts Options, ix *Index) (*parDecoder, Header, error) {
	defOpts := DefaultOptions()
	if opts.Workers <= 0 {
		opts.Workers = defOpts.Workers
	}
	autoChunk := opts.ChunkSize == 0
	if !autoChunk && opts.ChunkSize < 0 {
		opts.ChunkSize = 1 << 20
	}
	if opts.MaxChunkRatio <= 0 {
		opts.MaxChunkRatio = defOpts.MaxChunkRatio
	}
	if opts.WindowSize <= 0 {
		opts.WindowSize = defOpts.WindowSize
	}
	if opts.IndexSpacing <= 0 {
		opts.IndexSpacing = defOpts.IndexSpacing
	}
	if opts.ReadAhead <= 0 {
		opts.ReadAhead = max(2*opts.Workers, 2)
	}
	var hdr Header
	var deflateOff int64
	if opts.raw {
		deflateOff = base
	} else {
		var err error
		hdr, deflateOff, err = parseMemberHeader(ra, end, base)
		if err != nil {
			return nil, Header{}, err
		}
	}
	ws := opts.WindowSize
	histMax := ws
	if histMax < maxMatchOffset {
		histMax = maxMatchOffset
	}
	workers := opts.Workers
	var bgzfBlocks []bgzfBlock
	bgzfMode := false
	if !opts.raw {
		if _, _, _, ok := isBGZFHeader(ra, end, base); ok {
			blocks, _, berr := buildBGZFTable(boundedReaderAt{ra: ra, end: end}, end-base)
			if berr != nil {
				return nil, Header{}, berr
			}
			if base != 0 {
				// BGZF detection is only supported from offset 0; block table
				// offsets are relative to the start of the file.
				return nil, Header{}, fmt.Errorf("%w: BGZF with non-zero base", ErrHeader)
			}
			bgzfBlocks = blocks
			bgzfMode = true
		}
	}
	target := opts.ChunkSize
	if autoChunk {
		// Seed for buffer sizing and the bomb guard; the real target is
		// resolved from the first chunk's observed ratio.
		target = resolveAutoChunk(workers, -1, 0, 0, false)
		opts.ChunkSize = target
	}
	step := int64(opts.ChunkSize)
	if autoChunk {
		step = int64(min(autoChunkProbe, target))
	}
	if step < 32<<10 {
		step = 32 << 10
	}
	if end >= 0 {
		avail := end - deflateOff
		if half := avail / int64(max(2*workers, 2)); half < step {
			step = half
		}
		if step < 16<<10 {
			step = 16 << 10
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &parDecoder{
		ra:             ra,
		size:           end,
		opts:           opts,
		workers:        workers,
		initStep:       step,
		compStep:       step,
		gridPos:        []int64{deflateOff * 8},
		maxOut:         parMaxOutAuto(opts, autoChunk),
		verifyCRC:      opts.VerifyCRC && !opts.raw,
		ms:             opts.Multistream && !opts.raw,
		spacing:        int64(opts.IndexSpacing),
		ws:             ws,
		histMax:        histMax,
		readAhead:      opts.ReadAhead,
		keepIndex:      opts.KeepIndex && ix != nil,
		markMode:       markModeFor(opts, ix),
		liveCheckpoint: opts.LiveCheckpoints,
		liveLastBit:    -1,
		liveLastUnc:    -1,
		ix:             ix,
		ctx:            ctx,
		cancel:         cancel,
		chCh:           make(chan *parTask, max(64, 4*workers)),
		lastPoint:      -1,
		needFirst:      true,
		inMember:       true,
		curHeader:      hdr,
		deflateBit:     deflateOff * 8,
		memberStart:    0,
		curBit:         deflateOff * 8,
		curUnc:         0,
		pendingTasks:   make(map[int]*parTask),
		bgzf:           bgzfMode,
		blocks:         bgzfBlocks,
		autoChunk:      autoChunk,
		raw:            opts.raw,
	}
	d.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go d.worker()
	}
	return d, hdr, nil
}

// parMaxOut is the per-chunk decode cap. A single deflate block can decode
// far more than MaxChunkRatio*ChunkSize at high compression ratios (a
// 65 KiB BestSpeed block can expand to several MiB), so the cap never drops
// below a safe floor while still guarding against decompression bombs.
func parMaxOut(opts Options) int {
	capOut := opts.MaxChunkRatio * opts.ChunkSize
	if capOut < 64<<20 {
		capOut = 64 << 20
	}
	return capOut
}

// parMaxOutAuto keeps the bomb guard valid while an auto-tuned target can
// still grow up to autoChunkMax after the first chunk.
func parMaxOutAuto(opts Options, auto bool) int {
	if !auto {
		return parMaxOut(opts)
	}
	o := opts
	o.ChunkSize = max(o.ChunkSize, autoChunkMax)
	return parMaxOut(o)
}

func (d *parDecoder) worker() {
	defer d.wg.Done()
	sc := &decodeScratch{}
	for {
		select {
		case <-d.ctx.Done():
			return
		case t := <-d.chCh:
			if t == nil {
				return
			}
			if !t.cancelled.Load() {
				d.runTask(t, sc)
			}
			close(t.done)
		}
	}
}

func (d *parDecoder) runTask(t *parTask, sc *decodeScratch) {
	start := t.startBit
	if !t.exact {
		var ok bool
		if cap(sc.findBuf) < 4160 {
			sc.findBuf = make([]byte, 0, 4160)
		}
		start, ok = findCandidateBuf(d.ra, d.size, t.searchBit, t.searchLimit-t.searchBit, sc.findBuf)
		if !ok || start >= t.searchLimit || t.cancelled.Load() {
			return
		}
	}
	if t.cancelled.Load() {
		return
	}
	sc.outHint = outHintFor(t.hintTarget)
	if sc.outHint > d.maxOut {
		sc.outHint = d.maxOut
	}
	t.ch = decodeSegmentScratch(d.ra, d.size, start, t.stopBit, t.targetOut, d.maxOut, d.markMode, sc)
	t.ch.finalizeOutput()
}

// outHintFor returns the initial output-buffer capacity hint for a task.
// hintTarget is the chunk size resolved when the task was scheduled, not
// autoChunkMax, so buffers are not over-allocated at high worker counts.
// Workers must not read opts.ChunkSize: the consumer rewrites it on auto-tune.
func outHintFor(hintTarget int) int {
	if hintTarget <= 0 {
		hintTarget = 1 << 20
	}
	return hintTarget + hintTarget/4 + 64<<10
}

func (d *parDecoder) stop() {
	if d.closed {
		return
	}
	d.closed = true
	d.cancel()
	d.wg.Wait()
	putOutBuf(d.prevOut)
	d.prevOut = nil
}

// gridBit returns the compressed bit position of grid line g. Grid lines are
// recorded when tasks are scheduled so the positions stay fixed while the
// adaptive step changes between generations. Lines beyond the scheduled ones
// extrapolate with the current step.
func (d *parDecoder) gridBit(g int) int64 {
	if g < len(d.gridPos) {
		return d.gridPos[g]
	}
	return d.gridPos[len(d.gridPos)-1] + int64(g-(len(d.gridPos)-1))*d.compStep*8
}

// ensureGrid records grid lines up to index g using the current step.
func (d *parDecoder) ensureGrid(g int) {
	for len(d.gridPos) <= g {
		d.gridPos = append(d.gridPos, d.gridBit(len(d.gridPos)))
	}
}

// gridIndex returns the grid line at or before bit.
func (d *parDecoder) gridIndex(bit int64) int {
	if bit <= d.gridPos[0] {
		return 0
	}
	// Grid lines may have been scheduled with older steps, but they remain
	// strictly increasing so binary search is safe.
	i := sort.Search(len(d.gridPos), func(i int) bool { return d.gridPos[i] > bit })
	if i == 0 {
		return 0
	}
	if i == len(d.gridPos) {
		// Beyond the recorded lines: extrapolate with the current step.
		return len(d.gridPos) - 1 + int((bit-d.gridPos[len(d.gridPos)-1])/(d.compStep*8))
	}
	return i - 1
}

func (d *parDecoder) scheduleAhead() {
	if d.closed {
		return
	}
	if d.bgzf {
		d.scheduleBGZF()
		return
	}
	lookahead := d.workers + d.readAhead + 1
	limit := d.curGrid + lookahead
	if !d.ratioInit {
		// Until the first chunk confirms the observed compression ratio,
		// only schedule the exact first chunk; otherwise the whole lookahead
		// window is allocated at the initial (uncompressed-size) guess and
		// produces oversized chunks.
		limit = 0
	}
	for d.nextSched <= limit {
		g := d.nextSched
		var pStart, pNext int64
		t := &parTask{
			grid: g,
			gen:  d.gen,
			done: make(chan struct{}),
		}
		if g == 0 {
			// The first chunk has no observed ratio yet: decode directly from
			// the member start until ChunkSize output bytes then anchor the
			// adaptive grid at the confirmed end boundary.
			t.exact = true
			t.startBit = d.deflateBit
			t.targetOut = d.opts.ChunkSize
			if d.autoChunk {
				t.targetOut = min(autoChunkProbe, d.opts.ChunkSize)
			}
			t.hintTarget = d.opts.ChunkSize
			d.pendingTasks[g] = t
			select {
			case d.chCh <- t:
			case <-d.ctx.Done():
				close(t.done)
				return
			}
			d.nextSched++
			continue
		}
		d.ensureGrid(g + 1)
		pStart = d.gridBit(g)
		if d.size >= 0 && pStart >= d.size*8 {
			break
		}
		pNext = d.gridBit(g + 1)
		if d.size >= 0 && pNext > d.size*8 {
			pNext = d.size * 8
		}
		t.stopBit = pNext
		t.searchBit = pStart
		t.searchLimit = pNext
		t.hintTarget = d.opts.ChunkSize
		d.pendingTasks[g] = t
		select {
		case d.chCh <- t:
		case <-d.ctx.Done():
			close(t.done)
			return
		}
		d.nextSched++
	}
}

// scheduleBGZF queues one exact task per forthcoming BGZF block. Because
// every block is a standalone gzip member, each task is bounded exactly by
// the block's trailer and starts with an empty decode window.
func (d *parDecoder) scheduleBGZF() {
	lookahead := d.workers + d.readAhead + 1
	limit := d.curGrid + lookahead
	for d.nextSched <= limit && d.nextSched < len(d.blocks) {
		g := d.nextSched
		b := d.blocks[g]
		t := &parTask{
			grid:       g,
			gen:        d.gen,
			done:       make(chan struct{}),
			exact:      true,
			startBit:   b.deflateOff * 8,
			stopBit:    (b.blockEnd - 8) * 8,
			hintTarget: d.opts.ChunkSize,
		}
		d.pendingTasks[g] = t
		select {
		case d.chCh <- t:
		case <-d.ctx.Done():
			close(t.done)
			return
		}
		d.nextSched++
	}
}

// chunkUsable reports whether a speculative chunk decoded starting at the
// confirmed boundary curBit. A candidate found by header scanning can land a
// few bits earlier in the same byte as a stored deflate block: the 3-bit
// header plus byte alignment jumps to the same LEN/NLEN byte, so the decoded
// output and end boundary are identical.
func chunkUsable(ch *chunk, curBit int64) bool {
	if ch == nil || ch.err != nil {
		return false
	}
	if ch.startBit == curBit {
		return true
	}
	if !ch.firstStored || ch.startBit > curBit || curBit-ch.startBit >= 8 {
		return false
	}
	return (ch.startBit+3+7)>>3 == (curBit+3+7)>>3
}

// acquireChunk returns a chunk for d.curBit, using a completed speculative
// task when it lines up, or a synchronous decode otherwise.
func (d *parDecoder) acquireChunk() (*chunk, error) {
	g := d.curGrid
	t := d.pendingTasks[g]
	var ch *chunk
	if t != nil {
		<-t.done
		delete(d.pendingTasks, g)
		// A speculative chunk is usable only when it started at the confirmed
		// bit position (or equivalent stored-block candidate) and decoded
		// cleanly. Otherwise (false-positive candidate or speculative error
		// such as a bogus stored block tripping the bomb guard), fall back to
		// a synchronous decode.
		if chunkUsable(t.ch, d.curBit) {
			ch = t.ch
		}
	}
	if ch == nil {
		if d.bgzf {
			if g >= len(d.blocks) {
				return nil, io.EOF
			}
			b := d.blocks[g]
			ch = decodeSegmentScratch(d.ra, b.blockEnd-8, d.curBit, (b.blockEnd-8)*8, 0, d.maxOut, d.markMode, &d.serialScratch)
		} else {
			stopBit := d.gridBit(g + 1)
			if d.size >= 0 && stopBit > d.size*8 {
				stopBit = d.size * 8
			}
			targetOut := 0
			if !d.ratioInit {
				stopBit = 0
				targetOut = d.opts.ChunkSize
				if d.autoChunk {
					targetOut = min(autoChunkProbe, d.opts.ChunkSize)
				}
			}
			ch = decodeSegmentScratch(d.ra, d.size, d.curBit, stopBit, targetOut, d.maxOut, d.markMode, &d.serialScratch)
		}
		if ch.err != nil {
			return nil, ch.err
		}
	}
	return ch, nil
}

func (d *parDecoder) cancelSkipped() {
	for g, t := range d.pendingTasks {
		if g < d.curGrid {
			t.cancelled.Store(true)
			delete(d.pendingTasks, g)
		}
	}
}

func (d *parDecoder) updateHist(out []byte) {
	need := len(d.hist) + len(out)
	if need <= d.histMax && need <= cap(d.hist) {
		d.hist = append(d.hist, out...)
		return
	}
	keep := need
	if keep > d.histMax {
		keep = d.histMax
	}
	if cap(d.hist) < d.histMax {
		// Rare path (e.g. WindowSize larger than 32 KiB): allocate once at
		// the full history capacity so later calls stay allocation-free.
		nh := make([]byte, 0, max(d.histMax, 64<<10))
		d.hist = append(nh, d.hist...)
	}
	// Shift the retained tail to the front in place, then append out.
	if len(out) >= keep {
		copy(d.hist[:keep], out[len(out)-keep:])
		d.hist = d.hist[:keep]
		return
	}
	fromHist := keep - len(out)
	start := len(d.hist) - fromHist
	if start < 0 {
		start = 0
	}
	n := copy(d.hist[:fromHist], d.hist[start:])
	d.hist = append(d.hist[:n], out...)
}

// windowAt returns the last up to ws decoded bytes preceding the point
// outPrefix bytes into chunkOut, combining the prior history and the chunk
// prefix.
func (d *parDecoder) windowAt(chunkOut []byte, outPrefix int) []byte {
	ws := d.ws
	if outPrefix >= ws {
		return chunkOut[outPrefix-ws : outPrefix]
	}
	need := ws - outPrefix
	var prior []byte
	if need >= len(d.hist) {
		prior = d.hist
	} else {
		prior = d.hist[len(d.hist)-need:]
	}
	w := make([]byte, 0, len(prior)+outPrefix)
	w = append(w, prior...)
	w = append(w, chunkOut[:outPrefix]...)
	return w
}

// resolveAutoTarget applies the auto-tuning policy once the observed
// compression ratio of the current member is known.
func (d *parDecoder) resolveAutoTarget(bits, unc int64) {
	if !d.autoChunk || bits <= 0 || unc <= 0 {
		return
	}
	ratio := float64(bits) / 8 / float64(unc)
	estUnc := int64(-1)
	if d.size >= 0 {
		comp := d.size - d.deflateBit/8
		if comp > 0 {
			estUnc = int64(float64(comp) / ratio)
		}
	}
	target := resolveAutoChunk(d.workers, estUnc, d.opts.ChunkSize, ratio, true)
	if target != d.opts.ChunkSize {
		// maxOut stays at the autoChunkMax guard computed at construction so
		// worker goroutines never observe a changing cap.
		d.opts.ChunkSize = target
	}
}

func (d *parDecoder) resolveChunk(ch *chunk) ([]byte, error) {
	// The slice returned by the previous call is only valid until this one,
	// so its backing buffer can be recycled now.
	putOutBuf(d.prevOut)
	d.prevOut = nil
	defer func() {
		ch.out = nil
		releaseChunk(ch)
	}()
	out := ch.out
	hasSpans := len(ch.spans.spans) != 0
	if hasSpans {
		if d.bgzf {
			putOutBuf(out)
			return nil, fmt.Errorf("%w: BGZF block references previous block", ErrCorrupt)
		}
		if err := ch.spans.patch(d.hist, out); err != nil {
			putOutBuf(out)
			return nil, err
		}
	}
	var used []uint16
	if d.keepIndex && d.ix != nil && d.opts.SparseWindows && hasSpans {
		for _, mk := range ch.marks {
			absUnc := d.curUnc + int64(mk.out)
			if (d.needFirst || absUnc-d.lastPoint >= d.spacing) && !d.needFirst && mk.out == 0 {
				used = ch.spans.usedWindowIndices()
				break
			}
		}
	}
	if d.keepIndex && d.ix != nil {
		for _, mk := range ch.marks {
			absUnc := d.curUnc + int64(mk.out)
			if d.needFirst || absUnc-d.lastPoint >= d.spacing {
				var win []byte
				if !d.needFirst {
					win = d.windowAt(out, mk.out)
				}
				addCheckpoint(d.ix, mk.bitPos, absUnc, win)
				// Only a checkpoint at exactly the chunk start has a window
				// whose marker usage is fully described by this chunk.
				if d.opts.SparseWindows && !d.needFirst && mk.out == 0 && len(used) > 0 {
					d.ix.Points[len(d.ix.Points)-1].UsedWindow = used
				}
				d.needFirst = false
				d.lastPoint = absUnc
			}
		}
	}
	if d.liveCheckpoint != nil {
		for _, mk := range ch.marks {
			absUnc := d.curUnc + int64(mk.out)
			if mk.bitPos <= d.liveLastBit || absUnc <= d.liveLastUnc {
				continue
			}
			var win []byte
			if mk.out > 0 || len(d.hist) > 0 {
				win = append([]byte(nil), d.windowAt(out, mk.out)...)
			}
			d.liveCheckpoint(Checkpoint{
				CompressedBit: mk.bitPos,
				Uncompressed:  absUnc,
				Window:        win,
			})
			d.liveLastBit = mk.bitPos
			d.liveLastUnc = absUnc
		}
	}
	if d.verifyCRC {
		chunkCRC := ch.outCRC
		if hasSpans || !ch.crcReady {
			chunkCRC = crc32.ChecksumIEEE(out)
		}
		d.memberCrc = crc32Combine(d.memberCrc, chunkCRC, int64(len(out)))
		d.memberSize += uint32(len(out))
	}
	d.updateHist(out)
	d.curBit = ch.endBit
	d.curUnc += int64(len(out))
	d.prevOut = out
	if !d.bgzf && len(out) > 0 && d.curUnc > d.memberStart {
		// Adapt the compressed grid spacing from the observed compression
		// ratio so chunks continue to target ChunkSize uncompressed bytes.
		bits := d.curBit - d.deflateBit
		unc := d.curUnc - d.memberStart
		if bits > 0 && unc > 0 {
			d.resolveAutoTarget(bits, unc)
			step := int64(float64(d.opts.ChunkSize) * (float64(bits) / float64(unc)) / 8)
			if step < 16<<10 {
				step = 16 << 10
			}
			if step > 4<<20 {
				step = 4 << 20
			}
			d.compStep = step
			if !d.ratioInit {
				// The first chunk ended at an output-targeted boundary;
				// anchor the grid there instead of at the guessed step line.
				d.gridPos = append(d.gridPos[:1], d.curBit)
			}
			d.ratioInit = true
		}
	}
	return out, nil
}

func (d *parDecoder) finishIndex() {
	if d.keepIndex && d.ix != nil {
		d.ix.UncompressedSize = d.curUnc
	}
}

func (d *parDecoder) finishMember() error {
	if d.raw {
		d.finished = true
		d.finishIndex()
		return nil
	}
	footerOff := (d.curBit + 7) / 8
	if d.size >= 0 && footerOff+8 > d.size {
		return io.ErrUnexpectedEOF
	}
	var foot [8]byte
	if _, err := d.ra.ReadAt(foot[:], footerOff); err != nil {
		return io.ErrUnexpectedEOF
	}
	if d.verifyCRC {
		crc := le.Uint32(foot[0:4])
		isz := le.Uint32(foot[4:8])
		if crc != d.memberCrc || isz != d.memberSize {
			return ErrChecksum
		}
	}
	memberEnd := d.curUnc
	d.memberCrc, d.memberSize = 0, 0
	nextOff := footerOff + 8
	if !d.ms {
		d.finished = true
		d.finishIndex()
		return nil
	}
	hdr, deflateOff, err := parseMemberHeader(d.ra, d.size, nextOff)
	if errors.Is(err, io.EOF) {
		d.finished = true
		d.finishIndex()
		return nil
	}
	if err != nil {
		return err
	}
	for _, t := range d.pendingTasks {
		t.cancelled.Store(true)
	}
	d.pendingTasks = make(map[int]*parTask)
	d.gen++
	d.memberStart = memberEnd
	d.curHeader = hdr
	if d.onHeader != nil {
		d.onHeader(hdr)
	}
	d.deflateBit = deflateOff * 8
	d.curBit = d.deflateBit
	d.curUnc = d.memberStart
	d.hist = nil
	if d.keepIndex && d.ix != nil && d.memberStart-d.lastPoint >= d.spacing {
		addCheckpoint(d.ix, d.deflateBit, d.memberStart, nil)
		d.lastPoint = d.memberStart
		d.needFirst = false
	}
	d.liveLastBit = -1
	d.liveLastUnc = -1
	d.curGrid = 0
	d.nextSched = 0
	d.gridPos = append(d.gridPos[:0], d.deflateBit)
	d.ratioInit = false
	d.compStep = d.initStep
	return nil
}

// finishBGZFBlock validates the trailer of the just-decoded standalone block
// and advances to the next block in the table.
func (d *parDecoder) finishBGZFBlock() error {
	if d.curGrid < len(d.blocks) {
		b := d.blocks[d.curGrid]
		if b.blockEnd-8 != (d.curBit+7)/8 {
			return fmt.Errorf("%w: BGZF block %d ended at %d, want %d", ErrCorrupt, d.curGrid, (d.curBit+7)/8, b.blockEnd-8)
		}
		if d.verifyCRC {
			var foot [8]byte
			if _, err := d.ra.ReadAt(foot[:], b.blockEnd-8); err != nil {
				return io.ErrUnexpectedEOF
			}
			if le.Uint32(foot[0:4]) != d.memberCrc || le.Uint32(foot[4:8]) != d.memberSize {
				return ErrChecksum
			}
		}
	}
	d.curGrid++
	for _, t := range d.pendingTasks {
		t.cancelled.Store(true)
	}
	d.pendingTasks = make(map[int]*parTask)
	if !d.ms || d.curGrid >= len(d.blocks) {
		d.finished = true
		d.finishIndex()
		return nil
	}
	b := d.blocks[d.curGrid]
	d.curUnc = b.uncmp
	d.hist = nil
	d.curBit = b.deflateOff * 8
	d.memberCrc, d.memberSize = 0, 0
	d.nextSched = d.curGrid
	return nil
}

// next returns the next chunk of resolved uncompressed bytes, or io.EOF at
// the end of the (multi-member) stream.
func (d *parDecoder) next() ([]byte, error) {
	for {
		if d.fatal != nil {
			return nil, d.fatal
		}
		if d.finished {
			return nil, io.EOF
		}
		d.scheduleAhead()
		ch, err := d.acquireChunk()
		if err != nil {
			d.fatal = err
			return nil, err
		}
		final := ch.final
		out, err := d.resolveChunk(ch)
		if err != nil {
			d.fatal = err
			return nil, err
		}
		if final {
			if d.bgzf {
				if err := d.finishBGZFBlock(); err != nil {
					d.fatal = err
					return nil, err
				}
			} else if err := d.finishMember(); err != nil {
				d.fatal = err
				return nil, err
			}
		} else {
			if d.bgzf {
				d.fatal = fmt.Errorf("%w: BGZF block %d did not terminate", ErrCorrupt, d.curGrid)
				return nil, d.fatal
			}
			d.curGrid = d.gridIndex(d.curBit)
			d.cancelSkipped()
			// If the confirmed position moved past the point where the next
			// grid's speculative search started, replace that task with one
			// that searches forward from the confirmed boundary.
			if t := d.pendingTasks[d.curGrid]; t != nil && !t.exact && t.searchBit < d.curBit {
				// Keep a completed task that already starts exactly at the
				// confirmed boundary; otherwise replace it with one that
				// searches forward from curBit.
				usable := false
				select {
				case <-t.done:
					usable = chunkUsable(t.ch, d.curBit)
				default:
				}
				if !usable {
					t.cancelled.Store(true)
					stopBit := d.gridBit(d.curGrid + 1)
					if d.size >= 0 && stopBit > d.size*8 {
						stopBit = d.size * 8
					}
					nt := &parTask{
						grid:        d.curGrid,
						gen:         d.gen,
						done:        make(chan struct{}),
						stopBit:     stopBit,
						searchBit:   d.curBit,
						searchLimit: stopBit,
						hintTarget:  d.opts.ChunkSize,
					}
					d.pendingTasks[d.curGrid] = nt
					select {
					case d.chCh <- nt:
					case <-d.ctx.Done():
					}
				}
			}
		}
		if len(out) > 0 {
			return out, nil
		}
	}
}

// parallelReader adapts parDecoder to the Reader interface.
type parallelReader struct {
	dec     *parDecoder
	hdr     Header
	ms      bool
	stream  *streamDecoder
	pending []byte
	err     error
	closed  bool
}

func newParallelReader(ra io.ReaderAt, base, end int64, opts Options, ix *Index) (*parallelReader, error) {
	dec, hdr, err := newParDecoder(ra, base, end, opts, ix)
	if err != nil {
		return nil, err
	}
	return &parallelReader{dec: dec, hdr: hdr, ms: opts.Multistream}, nil
}

func (p *parallelReader) header() Header { return p.hdr }

func (p *parallelReader) setMultistream(v bool) {
	p.ms = v
	if p.dec != nil {
		p.dec.ms = v
	}
}

// ReadBuffer returns the next decoded chunk without copying. The returned
// slice is valid until the next call to Read, ReadBuffer, or Close.
func (p *parallelReader) ReadBuffer() ([]byte, error) {
	if len(p.pending) > 0 {
		b := p.pending
		p.pending = nil
		return b, nil
	}
	if p.err != nil {
		return nil, p.err
	}
	if p.closed {
		return nil, io.ErrClosedPipe
	}
	var data []byte
	var err error
	if p.stream != nil {
		data, err = p.stream.next()
	} else {
		data, err = p.dec.next()
	}
	if err != nil {
		p.err = err
		return nil, err
	}
	return data, nil
}

func (p *parallelReader) Read(b []byte) (int, error) {
	if len(b) == 0 {
		if p.err != nil {
			return 0, p.err
		}
		return 0, nil
	}
	data, err := p.ReadBuffer()
	if len(data) == 0 {
		return 0, err
	}
	n := copy(b, data)
	if n < len(data) {
		p.pending = data[n:]
	}
	return n, nil
}

func (p *parallelReader) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	if p.stream != nil {
		p.stream.stop()
	} else if p.dec != nil {
		p.dec.stop()
	}
	return nil
}
