//go:build amd64 || arm64

package gzip

import "unsafe"

// Little-endian CPUs with fast unaligned loads: a plain word access.

func uload64(b []byte, i int) uint64 {
	return *(*uint64)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(b)), i))
}

func ustore64(b []byte, i int, v uint64) {
	*(*uint64)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(b)), i)) = v
}
