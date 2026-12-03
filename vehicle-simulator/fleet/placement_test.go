package fleet

import (
	"slices"
	"testing"
	"time"
)

var testNodes = []string{"a:50051", "b:50051", "c:50051"}

func TestPreferredOrderIsDeterministic(t *testing.T) {
	first := preferredOrder(42, testNodes)
	second := preferredOrder(42, testNodes)
	if !slices.Equal(first, second) {
		t.Fatalf("order changed between calls: %v vs %v", first, second)
	}

	want := slices.Clone(testNodes)
	slices.Sort(first)
	if !slices.Equal(first, want) {
		t.Fatalf("order is not a permutation of nodes: %v", first)
	}
}

// Removing a node must only drop it from each order, never reshuffle the rest.
func TestPreferredOrderStableOnNodeRemoval(t *testing.T) {
	reduced := []string{"a:50051", "c:50051"}

	for id := uint32(1); id <= 300; id++ {
		want := slices.DeleteFunc(preferredOrder(id, testNodes), func(n string) bool {
			return n == "b:50051"
		})
		got := preferredOrder(id, reduced)
		if !slices.Equal(got, want) {
			t.Fatalf("id %d: removing b reshuffled order: got %v, want %v", id, got, want)
		}
	}
}

// The hash should spread first choices roughly evenly across nodes.
func TestPreferredOrderSpreads(t *testing.T) {
	counts := map[string]int{}
	for id := uint32(1); id <= 600; id++ {
		counts[preferredOrder(id, testNodes)[0]]++
	}
	for node, n := range counts {
		if n < 120 {
			t.Errorf("node %s got only %d/600 first choices", node, n)
		}
	}
}

func TestBackoffGrowsAndCaps(t *testing.T) {
	caps := []time.Duration{
		500 * time.Millisecond,
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
	}
	for attempt := 1; attempt <= 20; attempt++ {
		want := caps[min(attempt-1, len(caps)-1)]
		d := backoff(attempt)
		if d < 0 || d > want {
			t.Fatalf("attempt %d: backoff %v outside [0, %v]", attempt, d, want)
		}
	}
}
