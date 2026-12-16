package merkle

import (
	"crypto/md5"
	"sort"
	"strconv"
	"strings"

	"github.com/yadneshx17/grove-db/internal/types"
)

// invarient: same key+versions => same hash.
// One way: pull-only.
// Be deterministic.

type KeyHash struct {
	Key  types.Key
	Hash [16]byte
}

type Node struct {
	Hash  [16]byte
	Left  *Node
	Right *Node
	Key   types.Key // non-empty only on leaves
}

func HashKeyVersions(key types.Key, versions []types.Version) [16]byte {
	// copy so we don't mutate caller side
	vs := make([]types.Version, len(versions))
	copy(vs, versions)

	// Serialise each version deterministically, then sort versions.
	serialized := make([]string, 0, len(vs))
	for _, v := range vs {
		// Sort clock keys (mpa iteration is random in Go)
		nodeIds := make([]string, 0, len(v.Clock))
		for nodeId := range v.Clock {
			nodeIds = append(nodeIds, nodeId)
		}
		sort.Strings(nodeIds)

		var b strings.Builder
		b.WriteString(v.Value)
		b.WriteString("|")
		for i, nodeId := range nodeIds {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(nodeId)
			b.WriteByte('=')
			b.WriteString(strconv.FormatUint(v.Clock[nodeId], 10))
		}

		serialized = append(serialized, b.String())
	}
	sort.Strings(serialized)

	// final deterministic payload: key + all serialised versions.
	var b strings.Builder
	b.WriteString(string(key))
	b.WriteString("|")
	for _, s := range serialized {
		b.WriteString(s)
		b.WriteByte(';')
	}
	return md5.Sum([]byte(b.String()))
}

// sort leaves -> pair up levels  -> carry odd node -> return root.
func Build(entries []KeyHash) *Node {
	if len(entries) == 0 {
		return nil
	}

	// copy + sort entries by key
	// ex: cp = [{a,Ha}, {b,Hb}, {c,Hc}, {d,Hd}]
	cp := make([]KeyHash, len(entries))
	copy(cp, entries)
	sort.Slice(cp, func(i, j int) bool { return cp[i].Key < cp[j].Key })

	// make leaf nodes
	level := make([]*Node, 0, len(cp))
	for _, e := range cp {
		level = append(level, &Node{Hash: e.Hash, Key: e.Key})
	}

	// build upward until one root remain
	for len(level) > 1 {
		nextlvl := make([]*Node, 0, (len(level)+1)/2)
		for i := 0; i < len(level); i += 2 {
			if i+1 == len(level) {
				// odd node: carry up unchanged
				nextlvl = append(nextlvl, level[i])
				continue
			}
			left, right := level[i], level[i+1]
			nextlvl = append(nextlvl, &Node{
				Hash:  hashPair(left.Hash, right.Hash),
				Left:  left,
				Right: right,
			})
		}
		// overwrite next level
		level = nextlvl
	}
	return level[0]
}

func hashPair(left, right [16]byte) [16]byte {
	var buf [32]byte
	copy(buf[:16], left[:])
	copy(buf[16:], right[:])
	return md5.Sum(buf[:])
}

// Diff returns keys that local should fetch from remote (pull-only).
// local and remote must be sorted by Key.
func Diff(local, remote []KeyHash) []types.Key {
	// two-pointer
	i, j := 0, 0
	out := []types.Key{}
	for i < len(local) && j < len(remote) {
		lk, rk := local[i].Key, remote[j].Key
		switch {
		case lk == rk:
			if local[i].Hash != remote[j].Hash {
				out = append(out, lk) // same key, different state -> pull+mirge
			}
			i++
			j++
		case lk < rk:
			// only local has it ; remote missing. pull-only ignore.
			i++

		default: // lk > rk:
			// only remote has it; local missing -> pull
			out = append(out, rk)
			j++
		}
	}

	// remaining remote-only keys those are mising locally
	for ; j < len(remote); j++ {
		out = append(out, remote[j].Key)
	}

	return out
}
