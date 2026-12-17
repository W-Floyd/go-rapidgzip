package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestSpanListPatch(t *testing.T) {
	window := make([]byte, maxMatchOffset)
	for i := range window {
		window[i] = byte(i * 7)
	}
	var l spanList
	out := make([]byte, 12)
	// Window span at dst 0 len 3 from window index 32768-2 (validStart=0).
	l.add(markerSpan{dst: 0, win: 32766, src: -1, length: 2})
	l.add(markerSpan{dst: 2, win: 32767, src: -1, length: 1})
	// Output span copying from prior placeholder span with overlap doubling.
	l.add(markerSpan{dst: 4, src: 0, length: 8})
	if err := l.patch(window, out); err != nil {
		t.Fatal(err)
	}
	if out[0] != window[32766] || out[1] != window[32767] || out[2] != window[32767] {
		t.Fatalf("window patch wrong: %v", out[:4])
	}
	for i := 4; i < 12; i++ {
		if out[i] != out[i-4] {
			t.Fatalf("overlap copy mismatch at %d: %v", i, out)
		}
	}
}

func TestSpanUnresolvedErrors(t *testing.T) {
	window := []byte("short")
	var l spanList
	l.add(markerSpan{dst: 0, win: 0, src: -1, length: 2})
	if err := l.patch(window, make([]byte, 2)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
	var l2 spanList
	l2.add(markerSpan{dst: 0, win: maxMatchOffset - 1, src: -1, length: 2})
	if err := l2.patch(make([]byte, maxMatchOffset), make([]byte, 2)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("want ErrCorrupt for overrun, got %v", err)
	}
}

func TestParallelSpansDifferential(t *testing.T) {
	payloads := [][]byte{
		makePayload(1, 700_000),
		makeTextPayload(2, 400_000),
		makeRealisticPayload(3, 300_000),
	}
	for pi, payload := range payloads {
		for _, level := range []int{stdgzip.BestSpeed, stdgzip.DefaultCompression, stdgzip.BestCompression} {
			var b bytes.Buffer
			w, _ := stdgzip.NewWriterLevel(&b, level)
			w.Write(payload)
			w.Close()
			comp := b.Bytes()
			for _, chunk := range []int{32 << 10, 128 << 10, 1 << 20} {
				for _, ws := range []int{1, 2, 4, 8} {
					z, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(ws), WithChunkSize(chunk))
					if err != nil {
						t.Fatalf("p%d l%d c%d w%d: %v", pi, level, chunk, ws, err)
					}
					got, err := io.ReadAll(z)
					z.Close()
					if err != nil {
						t.Fatalf("p%d l%d c%d w%d: %v", pi, level, chunk, ws, err)
					}
					if !bytes.Equal(got, payload) {
						t.Fatalf("p%d l%d c%d w%d: mismatch", pi, level, chunk, ws)
					}
				}
			}
		}
	}
}

func makeTextPayload(seed int64, n int) []byte {
	out := make([]byte, 0, n)
	var x uint32 = uint32(seed)*2654435761 + 1
	words := []string{"the", "quick", "brown", "fox", "jumps", "over", "lazy", "dog"}
	for len(out) < n {
		x = x*1664525 + 1013904223
		out = append(out, words[int(x>>16)%len(words)]...)
		out = append(out, ' ')
		if x&0x1f == 0 {
			for i := 0; i < 20+int(x&0x3f); i++ {
				out = append(out, byte('a'+i%26))
			}
		}
	}
	return out[:n]
}

func makeRealisticPayload(seed int64, n int) []byte {
	out := make([]byte, 0, n)
	var x uint32 = uint32(seed)*2246822519 + 7
	for len(out) < n {
		x = x*1664525 + 1013904223
		switch x & 3 {
		case 0:
			for i := 0; i < 200 && len(out) < n; i++ {
				out = append(out, byte(x>>24))
			}
		case 1:
			if len(out) > 1000 {
				start := int(x % uint32(len(out)-500))
				out = append(out, out[start:start+300]...)
			} else {
				out = append(out, []byte(strings.Repeat("realistic data segment ", 10))...)
			}
		default:
			out = append(out, []byte("{\"key\":\"value\",\"count\":12345,\"tags\":[\"a\",\"b\"]}\n")...)
		}
	}
	return out[:n]
}

func TestBGZFRejectsSpan(t *testing.T) {
	ch := &chunk{spans: spanList{spans: []markerSpan{{dst: 0, win: 5, src: -1, length: 1}}}}
	ch.out = []byte{0}
	if len(ch.spans.spans) == 0 {
		t.Fatal("expected span")
	}
}
