package shardkv

import (
	"strconv"
	"testing"
	"time"
)

// A group whose servers are all down must not block Join, and it must still
// receive its shards, with their data, once its servers come up.
func TestJoinUnreachableGroup(t *testing.T) {
	tc := setup(t, "late", false)
	defer tc.cleanup()

	within := func(what string, limit time.Duration, f func()) {
		t.Helper()
		done := make(chan struct{})
		go func() { f(); close(done) }()
		select {
		case <-done:
		case <-time.After(limit):
			t.Fatalf("%s did not finish within %v", what, limit)
		}
	}

	const nkeys = 40
	ck := tc.clerk()
	checkAll := func() {
		for i := 0; i < nkeys; i++ {
			k := strconv.Itoa(i)
			if v := ck.Get(k); v != "v"+k {
				t.Errorf("key %s: got %q, want %q", k, v, "v"+k)
			}
		}
	}

	within("join of a running group", 30*time.Second, func() { tc.join(0) })
	within("writes", 30*time.Second, func() {
		for i := 0; i < nkeys; i++ {
			ck.Put(strconv.Itoa(i), "v"+strconv.Itoa(i))
		}
	})

	for _, s := range tc.groups[1].servers {
		s.kill()
	}
	within("join of a group that is down", 20*time.Second, func() { tc.join(1) })

	for i := range tc.groups[1].servers {
		tc.start1(1, i, false)
	}
	within("reads after the group came up", 60*time.Second, checkAll)

	owned := 0
	for _, gid := range tc.mck.Query(-1).Shards {
		if gid == tc.groups[1].gid {
			owned++
		}
	}
	if owned == 0 {
		t.Fatalf("the late group owns no shards, so the test checked nothing")
	}

	within("leave of the first group", 60*time.Second, func() { tc.leave(0) })
	within("reads from the late group", 60*time.Second, checkAll)
}
