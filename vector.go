package amber

import (
	"crypto/sha256"
	"math"
)

// A vector is kept as one signed byte for each dimension, a quarter of its
// size as float32. The bytes are scaled to the largest dimension; only the
// direction counts. In the database, the first bytes tell the model.

// modelTag is how many bytes tell the embedding model of a stored vector.
const modelTag = 8

func (s *Store) tag() []byte {
	h := sha256.Sum256([]byte(s.opts.Model))
	return h[:modelTag]
}

// quantize returns v in bytes, or false if it has no direction.
func quantize(v []float32) ([]int8, bool) {
	largest := 0.0
	for _, x := range v {
		if a := math.Abs(float64(x)); a > largest || math.IsNaN(a) {
			largest = a
		}
	}
	if largest == 0 || math.IsNaN(largest) || math.IsInf(largest, 0) {
		return nil, false
	}
	out := make([]int8, len(v))
	for i, x := range v {
		out[i] = int8(math.Round(float64(x) / largest * 127))
	}
	return out, true
}

// similarity returns the cosine similarity of two vectors of one length.
func similarity(a, b []int8) float64 {
	b = b[:len(a)]
	var ab, aa, bb int64
	for i, x := range a {
		x, y := int64(x), int64(b[i])
		ab += x * y
		aa += x * x
		bb += y * y
	}
	return float64(ab) / math.Sqrt(float64(aa)*float64(bb))
}

func encodeVector(tag []byte, v []int8) []byte {
	b := make([]byte, 0, len(tag)+len(v))
	b = append(b, tag...)
	for _, x := range v {
		b = append(b, byte(x))
	}
	return b
}

// decodeVector returns nil for a vector of another model.
func decodeVector(tag, b []byte) []int8 {
	if len(b) <= len(tag) || string(b[:len(tag)]) != string(tag) {
		return nil
	}
	v := make([]int8, len(b)-len(tag))
	for i, x := range b[len(tag):] {
		v[i] = int8(x)
	}
	return v
}
