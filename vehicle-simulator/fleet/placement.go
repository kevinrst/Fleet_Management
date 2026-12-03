package fleet

import (
	"cmp"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"time"
)

// preferredOrder ranks nodes by rendezvous hash so each vehicle sticks to one node.
func preferredOrder(id uint32, nodes []string) []string {
	order := slices.Clone(nodes)
	slices.SortFunc(order, func(a, b string) int {
		return cmp.Compare(hrw(id, b), hrw(id, a))
	})
	return order
}

func hrw(id uint32, node string) uint64 {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d@%s", id, node)
	return h.Sum64()
}

// backoff sleeps before retry n: 500ms doubling, capped at 30s, full jitter.
func backoff(attempt int) time.Duration {
	base := 500 * time.Millisecond << min(attempt-1, 6)
	if base > 30*time.Second {
		base = 30 * time.Second
	}
	return time.Duration(rand.Uint64N(uint64(base) + 1))
}
