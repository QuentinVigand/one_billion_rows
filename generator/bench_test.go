package main

import "testing"

func TestDo(t *testing.T) {
	do(1_000_000)
}

func BenchmarkDo(b *testing.B) {
	for b.Loop() {
		do(100_000)
	}
}
