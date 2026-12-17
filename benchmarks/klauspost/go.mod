module github.com/W-Floyd/go-rapidgzip/benchmarks/klauspost

go 1.27

require (
	github.com/W-Floyd/go-rapidgzip v0.0.0
	github.com/klauspost/compress v1.21.0
	github.com/klauspost/pgzip v1.3.1
)

replace github.com/W-Floyd/go-rapidgzip => ../..
