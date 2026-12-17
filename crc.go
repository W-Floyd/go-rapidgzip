package gzip

import "hash/crc32"

// crc32Combine returns the CRC32 (IEEE) of the concatenation of two byte
// sequences whose individual CRCs and the length of the second sequence are
// known. This is zlib's crc32_combine algorithm over GF(2).
func crc32Combine(crc1, crc2 uint32, len2 int64) uint32 {
	if len2 <= 0 {
		return crc1
	}
	// Put operator for one zero bit in odd: x^0 (identity) ... x^1.
	var even, odd [32]uint32
	odd[0] = 0xedb88320 // CRC-32 polynomial, reflected
	row := uint32(1)
	for n := 1; n < 32; n++ {
		odd[n] = row
		row <<= 1
	}
	gf2MatrixSquare(&even, &odd) // two bits
	gf2MatrixSquare(&odd, &even) // four bits
	for {
		gf2MatrixSquare(&even, &odd)
		if len2&1 != 0 {
			crc1 = gf2MatrixTimes(&even, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
		gf2MatrixSquare(&odd, &even)
		if len2&1 != 0 {
			crc1 = gf2MatrixTimes(&odd, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
	}
	return crc1 ^ crc2
}

func gf2MatrixTimes(mat *[32]uint32, vec uint32) uint32 {
	var sum uint32
	i := 0
	for vec != 0 {
		if vec&1 != 0 {
			sum ^= mat[i]
		}
		vec >>= 1
		i++
	}
	return sum
}

func gf2MatrixSquare(square, mat *[32]uint32) {
	for n := 0; n < 32; n++ {
		square[n] = gf2MatrixTimes(mat, mat[n])
	}
}

// crc32Of computes the IEEE CRC32 of b, used to fold a chunk's CRC in a worker
// goroutine.
func crc32Of(b []byte) uint32 {
	return crc32.ChecksumIEEE(b)
}
