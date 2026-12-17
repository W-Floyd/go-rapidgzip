package gzip

import (
    "bytes"
    "io"
    "os"
    "testing"
)

var probeData []byte

func BenchmarkProbeW8(b *testing.B) {
    if probeData == nil {
        probeData, _ = os.ReadFile("/tmp/real1g.gz")
    }
    if probeData == nil { b.Skip() }
    b.SetBytes(1 << 30)
    for i := 0; i < b.N; i++ {
        r, err := NewReaderAt(bytes.NewReader(probeData), int64(len(probeData)), WithWorkers(8))
        if err != nil { b.Fatal(err) }
        if _, err := io.Copy(io.Discard, r); err != nil { b.Fatal(err) }
        r.Close()
    }
}
