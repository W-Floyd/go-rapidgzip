// Command genunsafe writes inflate_unsafe.go; run it from the module root
// (go generate does).
package main

import (
	"log"
	"os"

	"github.com/W-Floyd/go-rapidgzip/internal/genunsafe"
)

func main() {
	src, err := os.ReadFile("inflate.go")
	if err != nil {
		log.Fatal(err)
	}
	out, err := genunsafe.Generate(src)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile("inflate_unsafe.go", out, 0o644); err != nil {
		log.Fatal(err)
	}
}
