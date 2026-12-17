package gzip

import "encoding/binary"

// Word and byte access for the fast decode loops. The u-prefixed forms (in
// le_unchecked*.go) skip bounds checks; only the generated unchecked loops
// use them, under the same invariants that keep these forms in range.

func load64(b []byte, i int) uint64     { return binary.LittleEndian.Uint64(b[i:]) }
func store64(b []byte, i int, v uint64) { binary.LittleEndian.PutUint64(b[i:], v) }
func store8(b []byte, i int, v byte)    { b[i] = v }
