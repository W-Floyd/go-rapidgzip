package gzip

// checkpointer turns the block boundaries a decoder confirms, in stream
// order, into index points and live checkpoint callbacks. A nil
// *checkpointer records nothing.
type checkpointer struct {
	ix        *Index // nil: no index capture
	spacing   int64
	lastPoint int64
	needFirst bool // next boundary is the stream's first point (windowless)

	live        LiveCheckpoint
	liveWindows bool
	liveLastBit int64
	liveLastUnc int64
	// deferred queues live checkpoints until release, for decoders that
	// confirm boundaries before the caller has read up to them.
	deferred bool
	queue    []Checkpoint
}

// newDeferredCheckpointer queues live checkpoints until release.
func newDeferredCheckpointer(ix *Index, opts options) *checkpointer {
	c := newCheckpointer(ix, opts.IndexSpacing, opts.LiveCheckpoints, opts.LiveCheckpointWindows)
	if c != nil {
		c.deferred = true
	}
	return c
}

// newCheckpointer returns nil when neither ix nor live is set.
func newCheckpointer(ix *Index, spacing int, live LiveCheckpoint, liveWindows bool) *checkpointer {
	if ix == nil && live == nil {
		return nil
	}
	return &checkpointer{
		ix:          ix,
		spacing:     int64(spacing),
		lastPoint:   -1,
		needFirst:   true,
		live:        live,
		liveWindows: liveWindows,
		liveLastBit: -1,
		liveLastUnc: -1,
	}
}

// block records a deflate block starting at bit with unc uncompressed bytes
// before it. window returns up to WindowSize preceding bytes and is called
// only when needed. It returns the index point added, or nil.
func (c *checkpointer) block(bit, unc int64, window func() []byte) *Point {
	if c == nil {
		return nil
	}
	var pt *Point
	if c.ix != nil && (c.needFirst || unc-c.lastPoint >= c.spacing) {
		var win []byte
		if !c.needFirst {
			win = window()
		}
		addCheckpoint(c.ix, bit, unc, win)
		pt = &c.ix.Points[len(c.ix.Points)-1]
		c.needFirst = false
		c.lastPoint = unc
	}
	// A boundary can repeat at the same offset (zero-length or stored
	// blocks after a speculative candidate); report each position once.
	if c.live != nil && bit > c.liveLastBit && unc > c.liveLastUnc {
		var win []byte
		if c.liveWindows {
			if w := window(); len(w) > 0 {
				win = append([]byte(nil), w...)
			}
		}
		cp := Checkpoint{CompressedBit: bit, Uncompressed: unc, Window: win}
		if c.deferred {
			c.queue = append(c.queue, cp)
		} else {
			c.live(cp)
		}
		c.liveLastBit, c.liveLastUnc = bit, unc
	}
	return pt
}

// release calls live for the queued checkpoints at or before read, the
// uncompressed bytes the caller has been given.
func (c *checkpointer) release(read int64) {
	if c == nil || len(c.queue) == 0 {
		return
	}
	i := 0
	for i < len(c.queue) && c.queue[i].Uncompressed <= read {
		c.live(c.queue[i])
		c.queue[i] = Checkpoint{}
		i++
	}
	n := copy(c.queue, c.queue[i:])
	c.queue = c.queue[:n]
}

// member records the first deflate block of a member after the first.
// Index points there carry no window: the member starts with an empty one.
func (c *checkpointer) member(bit, unc int64) {
	if c == nil {
		return
	}
	if c.ix != nil && unc-c.lastPoint >= c.spacing {
		addCheckpoint(c.ix, bit, unc, nil)
		c.lastPoint = unc
		c.needFirst = false
	}
	c.liveLastBit, c.liveLastUnc = -1, -1
}

// finish records the stream's total uncompressed size.
func (c *checkpointer) finish(unc int64) {
	if c != nil && c.ix != nil {
		c.ix.UncompressedSize = unc
	}
}
