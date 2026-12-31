package linear

import (
	"math/rand/v2"
	"testing"
)

func TestKnownHistories(t *testing.T) {
	put := func(call, ret int64, v string, existed bool) Op { return Op{Put, call, ret, v, existed} }
	get := func(call, ret int64, v string) Op { return Op{Get, call, ret, v, v != ""} }
	for _, c := range []struct {
		name string
		want bool
		ops  []Op
	}{
		{"empty", true, nil},
		{"read back", true, []Op{put(1, 2, "a", false), get(3, 4, "a")}},
		{"lost write", false, []Op{put(1, 2, "a", false), get(3, 4, "")}},
		{"stale read", false, []Op{put(1, 2, "a", false), put(3, 4, "b", true), get(5, 6, "a")}},
		{"concurrent read, old", true, []Op{put(1, 4, "a", false), get(2, 3, "")}},
		{"concurrent read, new", true, []Op{put(1, 4, "a", false), get(2, 3, "a")}},
		{"reads go back in time", false, []Op{put(1, 8, "a", false), get(2, 3, "a"), get(4, 5, "")}},
		{"pending write seen", true, []Op{put(1, Pending, "a", false), get(2, 3, "a")}},
		{"pending write not seen", true, []Op{put(1, Pending, "a", false), get(2, 3, "")}},
		{"pending write seen, then not", false, []Op{put(1, Pending, "a", false), get(2, 3, "a"), get(4, 5, "")}},
		{"applied twice", false, []Op{put(1, 2, "a", false), put(3, 4, "b", true), get(5, 6, "b"), get(7, 8, "a")}},
		{"delete reports wrongly", false, []Op{put(1, 2, "a", false), {Delete, 3, 4, "", false}}},
	} {
		if got := Check(c.ops); got != c.want {
			t.Errorf("%s: got %v", c.name, got)
		}
	}
}

// slow tries every order.
func slow(ops []Op, used []bool, s state) bool {
	finished := true
	for i, op := range ops {
		if !used[i] && op.Return != Pending {
			finished = false
		}
	}
	if finished {
		return true
	}
next:
	for i, op := range ops {
		if used[i] {
			continue
		}
		for j, other := range ops {
			if !used[j] && other.Return < op.Call {
				continue next
			}
		}
		if after, ok := op.apply(s); ok {
			used[i] = true
			if slow(ops, used, after) {
				used[i] = false
				return true
			}
			used[i] = false
		}
	}
	return false
}

func TestAgainstBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	yes := 0
	const rounds = 30000
	for range rounds {
		ops := make([]Op, 1+r.IntN(6))
		times := r.Perm(2 * len(ops))
		for i := range ops {
			a, b := int64(times[2*i]), int64(times[2*i+1])
			op := Op{Kind: Kind(r.IntN(3)), Call: min(a, b), Return: max(a, b), Existed: r.IntN(3) > 0}
			if op.Kind == Put || op.Kind == Get && op.Existed {
				op.Value = string(rune('a' + r.IntN(2)))
			}
			if r.IntN(6) == 0 {
				op.Return = Pending
			}
			ops[i] = op
		}
		want := slow(ops, make([]bool, len(ops)), state{})
		if got := Check(ops); got != want {
			t.Fatalf("got %v, brute force says %v: %+v", got, want, ops)
		}
		if want {
			yes++
		}
	}
	if yes < rounds/20 || yes > rounds*19/20 {
		t.Fatalf("unbalanced test: %d of %d histories are linearizable", yes, rounds)
	}
}
