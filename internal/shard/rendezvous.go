package shard

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// StatefulSetPeers generates deterministic peer identifiers ("0", "1", ..., "N-1")
// for a StatefulSet of size count.
func StatefulSetPeers(count int) []string {
	if count <= 1 {
		return []string{"0"}
	}
	peers := make([]string, count)
	for i := 0; i < count; i++ {
		peers[i] = fmt.Sprintf("%d", i)
	}
	return peers
}

// Owner selects the owning peer for key using Rendezvous (Highest Random Weight)
// Hashing. Scaling the peer list up or down moves only ~1/N keys.
func Owner(key string, peers []string) string {
	if len(peers) == 0 {
		return ""
	}
	bestPeer := peers[0]
	bestScore := score(key, bestPeer)
	for _, peer := range peers[1:] {
		s := score(key, peer)
		if s > bestScore || (s == bestScore && peer < bestPeer) {
			bestScore = s
			bestPeer = peer
		}
	}
	return bestPeer
}

// FilterOwned returns the subset of keys owned by self among peers.
func FilterOwned(keys []string, self string, peers []string) []string {
	var owned []string
	for _, k := range keys {
		if Owner(k, peers) == self {
			owned = append(owned, k)
		}
	}
	return owned
}

func score(key, peer string) uint64 {
	h := sha256.New()
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(peer))
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return binary.BigEndian.Uint64(sum[:8])
}
