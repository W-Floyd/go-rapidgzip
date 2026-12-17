package main

import (
	"bytes"
	stdgzip "compress/gzip"
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	gzip "github.com/W-Floyd/go-rapidgzip"
)

func buildRGZ(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "rgz")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	cmd.Dir = "."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

func payloadFixture(n int) []byte {
	out := make([]byte, 0, n)
	words := []string{"alpha ", "beta ", "gamma ", "delta ", "eps ", "zeta "}
	for i := 0; len(out) < n; i++ {
		out = append(out, words[i%len(words)]...)
		out = append(out, byte(i*7))
	}
	return out[:n]
}

func writeGzipFixture(t *testing.T, dir string, payload []byte) string {
	t.Helper()
	var buf bytes.Buffer
	w, err := stdgzip.NewWriterLevel(&buf, stdgzip.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "fixture.gz")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func runRGZ(t *testing.T, bin string, dir string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Dir = dir
	var ob, eb bytes.Buffer
	cmd.Stdout = &ob
	cmd.Stderr = &eb
	err := cmd.Run()
	code = 0
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else {
			t.Fatalf("run %v: %v", args, err)
		}
	}
	return ob.String(), eb.String(), code
}

func TestCLIIndexInfoReadRoundtrip(t *testing.T) {
	bin := buildRGZ(t)
	dir := t.TempDir()
	payload := payloadFixture(2 << 20)
	gzPath := writeGzipFixture(t, dir, payload)
	idxPath := filepath.Join(dir, "fixture.gzidx")

	if _, stderr, code := runRGZ(t, bin, dir, "index", "-spacing", "65536", "-o", idxPath, gzPath); code != 0 {
		t.Fatalf("index exit %d: %s", code, stderr)
	}
	ix, err := gzip.ReadIndexFile(idxPath)
	if err != nil {
		t.Fatalf("ReadIndexFile: %v", err)
	}
	if ix.UncompressedSize != int64(len(payload)) {
		t.Fatalf("uncompressed_size = %d, want %d", ix.UncompressedSize, len(payload))
	}
	if ix.PointCount() == 0 {
		t.Fatal("index has no points")
	}

	stdout, stderr, code := runRGZ(t, bin, dir, "info", gzPath, idxPath)
	if code != 0 {
		t.Fatalf("info exit %d: %s", code, stderr)
	}
	if !strings.Contains(stdout, "points:") || strings.Contains(stdout, "points: 0") {
		t.Fatalf("info points line missing/zero:\n%s", stdout)
	}
	if !strings.Contains(stdout, "uncompressed_size: 2097152") {
		t.Fatalf("info uncompressed_size missing:\n%s", stdout)
	}

	stdout, stderr, code = runRGZ(t, bin, dir, "read", "-i", idxPath, "-offset", "100000", "-size", "50000", gzPath)
	if code != 0 {
		t.Fatalf("read exit %d: %s", code, stderr)
	}
	if stdout != string(payload[100000:150000]) {
		t.Fatalf("read output mismatch: got %d bytes", len(stdout))
	}

	_, stderr, code = runRGZ(t, bin, dir, "decode", "-p", "1", gzPath)
	if code != 0 {
		t.Fatalf("decode -p 1 exit %d: %s", code, stderr)
	}
	// Decode to files for byte comparison (stdout is captured as string above;
	// re-run via -o to compare reliably for binary data).
	out1 := filepath.Join(dir, "out1")
	out4 := filepath.Join(dir, "out4")
	if _, stderr, code := runRGZ(t, bin, dir, "decode", "-p", "1", "-o", out1, gzPath); code != 0 {
		t.Fatalf("decode -p 1 -o exit %d: %s", code, stderr)
	}
	if _, stderr, code := runRGZ(t, bin, dir, "decode", "-p", "4", "-o", out4, gzPath); code != 0 {
		t.Fatalf("decode -p 4 -o exit %d: %s", code, stderr)
	}
	b1, err := os.ReadFile(out1)
	if err != nil {
		t.Fatal(err)
	}
	b4, err := os.ReadFile(out4)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b1, payload) {
		t.Fatal("decode -p 1 output mismatch")
	}
	if !bytes.Equal(b1, b4) {
		t.Fatal("decode -p 1 and -p 4 outputs differ")
	}
}

func TestCLIDecodeMatchesLibrary(t *testing.T) {
	bin := buildRGZ(t)
	dir := t.TempDir()
	payload := payloadFixture(1<<20 + 12345)
	gzPath := writeGzipFixture(t, dir, payload)

	var stdout, stderr bytes.Buffer
	cmd := exec.Command(bin, "decode", "-p", "2", gzPath)
	cmd.Dir = dir
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("decode: %v\n%s", err, stderr.String())
	}

	f, err := os.Open(gzPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r, err := gzip.NewReaderWithOptions(f, gzip.WithWorkers(2))
	if err != nil {
		t.Fatal(err)
	}
	var want bytes.Buffer
	if _, err := want.ReadFrom(r); err != nil {
		t.Fatal(err)
	}
	r.Close()
	if !bytes.Equal(stdout.Bytes(), want.Bytes()) || !bytes.Equal(want.Bytes(), payload) {
		t.Fatal("CLI decode output differs from library decode")
	}
}

func TestCLIErrorExitCodes(t *testing.T) {
	bin := buildRGZ(t)
	dir := t.TempDir()
	payload := payloadFixture(256 << 10)
	gzPath := writeGzipFixture(t, dir, payload)

	// Corrupt gzip file -> exit 1 with stderr.
	corrupt := filepath.Join(dir, "corrupt.gz")
	raw, err := os.ReadFile(gzPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-8] ^= 0xff
	if err := os.WriteFile(corrupt, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, stderr, code := runRGZ(t, bin, dir, "decode", corrupt); code != 1 || stderr == "" {
		t.Fatalf("corrupt decode: code=%d stderr=%q", code, stderr)
	}

	// Mismatched index -> exit 1 mentioning mismatch/invalid.
	idxPath := filepath.Join(dir, "bad.gzidx")
	if _, stderr, code := runRGZ(t, bin, dir, "index", "-spacing", "32768", "-o", idxPath, gzPath); code != 0 {
		t.Fatalf("index exit %d: %s", code, stderr)
	}
	idxBytes, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint64(idxBytes[7:15], uint64(len(raw)+100))
	if err := os.WriteFile(idxPath, idxBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	_, stderr, code := runRGZ(t, bin, dir, "read", "-i", idxPath, "-offset", "0", "-size", "10", gzPath)
	if code != 1 {
		t.Fatalf("mismatched index read: code=%d stderr=%q", code, stderr)
	}
	if stderr == "" {
		t.Fatal("mismatched index read: expected stderr message")
	}

	// Unknown subcommand -> exit 2.
	if _, _, code := runRGZ(t, bin, dir, "frobnicate"); code != 2 {
		t.Fatalf("unknown subcommand: code=%d want 2", code)
	}
}
