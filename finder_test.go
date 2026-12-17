package gzip

import "testing"

func TestFindCandidateMatchesBitScan(t *testing.T) {
	// For every compressed stream in the differential corpus, compare
	// findCandidateFrom over a window against a reference loop calling
	// checkDeflateHeader at every bit position.
	for _, tc := range buildDifferentialCases(t) {
		def := tc.comp[10 : len(tc.comp)-8]
		if len(def) > 1<<10 {
			def = def[:1<<10]
		}
		limit := len(def) * 8
		for start := 0; start < limit; start += 8 {
			ref, refOK := -1, false
			for pos := start; pos < limit; pos++ {
				if checkDeflateHeader(def, pos) {
					ref, refOK = pos, true
					break
				}
			}
			got, gotOK := findCandidateFrom(def, start, limit)
			if refOK != gotOK || (refOK && ref != got) {
				t.Fatalf("%s start %d: findCandidateFrom=%d,%v reference=%d,%v", tc.name, start, got, gotOK, ref, refOK)
			}
		}
	}
}
