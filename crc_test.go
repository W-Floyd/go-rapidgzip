package gzip

import (
	"hash/crc32"
	"testing"
)

func TestCRC32Combine(t *testing.T) {
	cases := []struct{ a, b string }{
		{"", ""},
		{"a", ""},
		{"", "b"},
		{"hello ", "world"},
		{"0123456789abcdef", "fedcba9876543210"},
	}
	for _, c := range cases {
		got := crc32Combine(crc32.ChecksumIEEE([]byte(c.a)), crc32.ChecksumIEEE([]byte(c.b)), int64(len(c.b)))
		want := crc32.ChecksumIEEE([]byte(c.a + c.b))
		if got != want {
			t.Fatalf("crc32Combine(%q,%q) = %#x, want %#x", c.a, c.b, got, want)
		}
	}
	// Multi-part fold must equal one-shot CRC.
	data := []byte("the quick brown fox jumps over the lazy dog")
	var crc uint32
	for i := 0; i < len(data); i += 7 {
		end := i + 7
		if end > len(data) {
			end = len(data)
		}
		crc = crc32Combine(crc, crc32.ChecksumIEEE(data[i:end]), int64(end-i))
	}
	if want := crc32.ChecksumIEEE(data); crc != want {
		t.Fatalf("folded crc = %#x, want %#x", crc, want)
	}
}
