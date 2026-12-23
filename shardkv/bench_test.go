package shardkv

// Benchmarks for the sharded key/value service. They reuse setup(), join(),
// clerk() and cleanup() from shardkv_test.go.
//
// These are Go Benchmarks, not Tests, so a plain "go test" (or "go test -v")
// still runs only the tests. Each benchmark is one fixed-length run and
// must be run with -benchtime=1x, ideally one per process: see bench/run_all.sh.
//
//	go test ./shardkv -run '^$' -bench 'Cluster$'  -benchtime 1x
//	go test ./shardkv -run '^$' -bench 'Recovery$' -benchtime 1x
//	go test ./shardkv -run '^$' -bench 'Loss$'     -benchtime 1x
//
// Settings come from the environment (all optional):
//
//	BENCH_CLIENTS     concurrent clients (default 16)
//	BENCH_SECS        length of the timed window in seconds (default 20, Recovery 30)
//	BENCH_UNRELIABLE  1 = shardkv servers drop requests and replies
//	BENCH_KILL        Recovery: first | other | control (default first)
//	BENCH_KILL_AT     Recovery: second at which the server is killed (default 10)
//	BENCH_PROBES      Loss: number of RPCs per probe (default 20000)
//	BENCH_REPEAT      repeat number, copied into the rows
//	BENCH_OUT         directory that receives CSV rows (nothing is written if unset)
//	BENCH_CPUPROFILE  file for a CPU profile of the timed window only

import (
	"encoding/csv"
	"fmt"
	"math"
	"math/rand"
	"net/rpc"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"umich.edu/eecs491/proj4/common"
	"umich.edu/eecs491/proj4/paxos"
	"umich.edu/eecs491/proj4/shardmaster"
)

// ---------------------------------------------------------------------------
// Workload
//
// 50% Get, 25% Put, 25% Append.
// Shared keys: benchKeys keys, uniformly random, preloaded. A Put writes
// benchValueLen bytes. An Append adds one token of about 12 bytes. Puts and
// Appends are equally likely, so a value gets about one Append between Puts
// and stays near benchValueLen bytes.
// Audit keys: one in auditOneIn Gets and Appends goes to a key that only this
// client writes, and only with Append. Its exact contents are therefore known.
// ---------------------------------------------------------------------------

const (
	benchKeys     = 512
	benchValueLen = 100
	auditOneIn    = 8
	preloadClient = 9999
	drainLimit    = 60 * time.Second // wait for in-flight ops after the window
)

const (
	kGet = iota
	kPut
	kAppend
)

var kindNames = []string{"Get", "Put", "Append"}

type opRec struct {
	start, end time.Duration // since the start of the timed window
	kind       int
	group      int
}

func envInt(name string, def int) int {
	if s := os.Getenv(name); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil {
			panic(name + ": " + err.Error())
		}
		return v
	}
	return def
}

func envStr(name, def string) string {
	if s := os.Getenv(name); s != "" {
		return s
	}
	return def
}

// ---------------------------------------------------------------------------
// CSV output
// ---------------------------------------------------------------------------

// Every header starts with these columns so that bench/run_all.sh can write a
// failure row for a process that died without reporting.
var commonCols = []string{"config", "repeat", "status", "detail"}

var headers = map[string][]string{
	"throughput": append(slices.Clone(commonCols),
		"mode", "clients", "op_type", "window_s", "ops_completed_in_window",
		"ops_per_sec", "latency_samples", "p50_ms", "p99_ms", "min_ms", "max_ms",
		"first_quarter_ops_per_sec", "last_quarter_ops_per_sec",
		"gomaxprocs", "go_version", "shards_per_group", "ops_per_group",
		"audit_appends", "audit_keys", "max_value_len",
		"paxos_log_probed", "paxos_instances_retained_server0",
		"heap_mb_start", "heap_mb_end", "goroutines_end",
		"process_cpu_s", "drain_ms", "start_unix"),
	"recovery": append(slices.Clone(commonCols),
		"clients", "window_s", "killed_gid", "killed_server_index", "kill_at_ms",
		"group_ops_total", "all_groups_ops_per_sec",
		"group_pre_ops_per_sec", "group_post_ops_per_sec", "group_last5s_ops_per_sec",
		"longest_gap_before_ms", "longest_gap_first_1s_after_ms", "longest_gap_after_10s_ms", "longest_gap_after_ms",
		"longest_gap_after_starts_ms_from_kill",
		"kill_to_first_completion_ms", "recovery_ms", "recovered",
		"group_max_latency_before_ms", "group_max_latency_after_ms", "ops_in_flight_at_kill", "in_flight_max_latency_ms",
		"gomaxprocs", "go_version", "shards_per_group",
		"audit_appends", "audit_keys", "start_unix"),
	"recovery_timeline": {"config", "repeat", "gid", "is_killed_group", "bin_start_ms", "kill_at_ms", "ops_completed"},
	"recovery_ops":      {"config", "repeat", "gid", "op_type", "start_us", "end_us"},
	"loss": append(slices.Clone(commonCols),
		"probe", "rpcs", "caller_saw_failure", "failure_pct",
		"failure_pct_ci95_low", "failure_pct_ci95_high",
		"request_dropped", "request_dropped_pct",
		"reply_dropped", "reply_dropped_pct_of_all", "reply_dropped_pct_of_processed"),
}

// BenchmarkHeaders writes <name>.header files; used by bench/run_all.sh.
func BenchmarkHeaders(b *testing.B) {
	dir := os.Getenv("BENCH_OUT")
	if dir == "" {
		b.Skip("BENCH_OUT not set")
	}
	for name, h := range headers {
		if err := os.WriteFile(filepath.Join(dir, name+".header"), []byte(strings.Join(h, ",")+"\n"), 0644); err != nil {
			b.Fatal(err)
		}
	}
}

func writeRows(b *testing.B, name string, rows [][]string) {
	dir := os.Getenv("BENCH_OUT")
	if dir == "" {
		return
	}
	f, err := os.Create(filepath.Join(dir, name+".rows"))
	if err != nil {
		b.Fatal(err)
	}
	w := csv.NewWriter(f)
	for _, r := range rows {
		if len(r) != len(headers[name]) {
			b.Fatalf("%s: row has %d columns, header has %d", name, len(r), len(headers[name]))
		}
		w.Write(r)
	}
	w.Flush()
	if err := w.Error(); err != nil {
		b.Fatal(err)
	}
	if err := f.Close(); err != nil {
		b.Fatal(err)
	}
}

func ms(d time.Duration) string { return strconv.FormatFloat(float64(d)/1e6, 'f', 3, 64) }
func f1(v float64) string       { return strconv.FormatFloat(v, 'f', 2, 64) }
func it(v int) string           { return strconv.Itoa(v) }

// ---------------------------------------------------------------------------
// Cluster
// ---------------------------------------------------------------------------

type benchCluster struct {
	*tCluster
	b          *testing.B
	config     shardmaster.Config
	gidToGroup map[int64]int
}

// startCluster starts 3 groups x 3 servers plus 3 shard masters, joins all
// groups and checks that every shard is assigned. Join only returns after the
// new owners have installed their shards.
func startCluster(b *testing.B, tag string, unreliable bool) *benchCluster {
	procs := runtime.GOMAXPROCS(0)
	tc := setup(nil, tag, unreliable)
	runtime.GOMAXPROCS(procs) // setup() forces 4; go back to the default

	for gi := range tc.groups {
		tc.join(gi)
	}
	bc := &benchCluster{tCluster: tc, b: b, gidToGroup: map[int64]int{}}
	for gi, g := range tc.groups {
		bc.gidToGroup[g.gid] = gi
	}
	bc.config = tc.mck.Query(-1)
	counts := make([]int, len(tc.groups))
	for s, gid := range bc.config.Shards {
		gi, ok := bc.gidToGroup[gid]
		if !ok {
			b.Fatalf("shard %d is not assigned (gid %d)", s, gid)
		}
		counts[gi]++
	}
	for gi, n := range counts {
		if n == 0 {
			b.Fatalf("group %d has no shards", gi)
		}
	}
	return bc
}

func (bc *benchCluster) groupOf(key string) int {
	return bc.gidToGroup[bc.config.Shards[common.Key2Shard(key)]]
}

func (bc *benchCluster) shardsPerGroup() string {
	n := make([]int, len(bc.groups))
	for _, gid := range bc.config.Shards {
		n[bc.gidToGroup[gid]]++
	}
	return joinInts(n)
}

func joinInts(n []int) string {
	s := make([]string, len(n))
	for i, v := range n {
		s[i] = strconv.Itoa(v)
	}
	return strings.Join(s, "/")
}

// ---------------------------------------------------------------------------
// Values and checking
// ---------------------------------------------------------------------------

func sharedKey(i int) string { return fmt.Sprintf("key-%04d", i) }

// token is a unique, self-delimiting record of one write: "P<client>.<seq>;"
// or "A<client>.<seq>;".
func token(kind byte, client, seq int) string {
	return string(kind) + strconv.Itoa(client) + "." + strconv.Itoa(seq) + ";"
}

func putValue(client, seq int) string {
	t := token('P', client, seq)
	return t + strings.Repeat("x", benchValueLen-1-len(t)) + ";"
}

// checkShared verifies the value of a shared key: it starts with one whole Put
// value, followed by append tokens, and each client's tokens appear once and
// in the order that client issued them.
func checkShared(v string) error {
	if len(v) < benchValueLen || v[0] != 'P' {
		return fmt.Errorf("malformed value %.80q", v)
	}
	last := map[int]int{}
	parse := func(tok string, kind byte) error {
		c, s, ok := strings.Cut(tok[1:], ".")
		ci, e1 := strconv.Atoi(c)
		si, e2 := strconv.Atoi(s)
		if !ok || tok[0] != kind || e1 != nil || e2 != nil {
			return fmt.Errorf("malformed token %q", tok)
		}
		if prev, seen := last[ci]; seen && si <= prev {
			return fmt.Errorf("client %d: token %d after %d (duplicate or out of order)", ci, si, prev)
		}
		last[ci] = si
		return nil
	}
	head := v[:benchValueLen]
	if err := parse(head[:strings.IndexByte(head, ';')], 'P'); err != nil {
		return err
	}
	rest := v[benchValueLen:]
	for rest != "" {
		i := strings.IndexByte(rest, ';')
		if i < 1 {
			return fmt.Errorf("malformed tail %.80q", rest)
		}
		if err := parse(rest[:i], 'A'); err != nil {
			return err
		}
		rest = rest[i+1:]
	}
	return nil
}

type benchClient struct {
	id     int
	ck     *Clerk
	rng    *rand.Rand
	seq    int
	audit  []string // audit key per group
	expect []string // exact expected contents of audit[g]
	nAudit int
	maxLen int
	recs   []opRec
	errs   []string
}

func (c *benchClient) fail(format string, a ...interface{}) {
	if len(c.errs) < 5 {
		c.errs = append(c.errs, fmt.Sprintf(format, a...))
	}
}

// one runs a single random operation and records it.
func (c *benchClient) one(bc *benchCluster, t0 time.Time) {
	kind := []int{kGet, kGet, kPut, kAppend}[c.rng.Intn(4)]
	audit := kind != kPut && c.rng.Intn(auditOneIn) == 0
	ag := c.rng.Intn(len(c.audit))
	key := sharedKey(c.rng.Intn(benchKeys))
	if audit {
		key = c.audit[ag]
	}
	c.seq++

	var arg, got string
	switch kind {
	case kPut:
		arg = putValue(c.id, c.seq)
	case kAppend:
		arg = token('A', c.id, c.seq)
	}

	start := time.Since(t0)
	switch kind {
	case kGet:
		got = c.ck.Get(key)
	case kPut:
		c.ck.Put(key, arg)
	case kAppend:
		c.ck.Append(key, arg)
	}
	end := time.Since(t0)
	c.recs = append(c.recs, opRec{start, end, kind, bc.groupOf(key)})

	switch {
	case kind == kAppend && audit:
		c.expect[ag] += arg
		c.nAudit++
	case kind == kGet && audit:
		if got != c.expect[ag] {
			c.fail("audit Get(%s) during run: got %d bytes, want %d", key, len(got), len(c.expect[ag]))
		}
	case kind == kGet:
		c.maxLen = max(c.maxLen, len(got))
		if err := checkShared(got); err != nil {
			c.fail("Get(%s): %v", key, err)
		}
	}
}

// preload Puts every shared key once, which also shows that every shard serves.
func (bc *benchCluster) preload(clients []*benchClient) {
	shards := map[int]bool{}
	for i := 0; i < benchKeys; i++ {
		shards[common.Key2Shard(sharedKey(i))] = true
	}
	if len(shards) != common.NShards {
		bc.b.Fatalf("shared keys cover only %d of %d shards", len(shards), common.NShards)
	}
	const loaders = 16
	var wg sync.WaitGroup
	for l := 0; l < loaders; l++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := bc.clerk()
			for i := l; i < benchKeys; i += loaders {
				ck.Put(sharedKey(i), putValue(preloadClient, i+1))
			}
		}()
	}
	wg.Wait()
}

func (bc *benchCluster) makeClients(n int) []*benchClient {
	seed := time.Now().UnixNano()
	cs := make([]*benchClient, n)
	for i := range cs {
		c := &benchClient{
			id: i, ck: bc.clerk(), rng: rand.New(rand.NewSource(seed + int64(i))),
			recs: make([]opRec, 0, 1<<14),
		}
		for g := range bc.groups {
			for j := 0; ; j++ {
				k := fmt.Sprintf("audit-c%d-g%d-%d", i, g, j)
				if bc.groupOf(k) == g {
					c.audit = append(c.audit, k)
					break
				}
			}
		}
		c.expect = make([]string, len(c.audit))
		cs[i] = c
	}
	return cs
}

type runResult struct {
	recs    []opRec // every operation that finished, sorted by end time
	drain   time.Duration
	hung    int
	startAt time.Time
	cpu     time.Duration
}

// run drives the clients for window. Clients stop issuing at the deadline and
// finish the operation they are in.
func (bc *benchCluster) run(clients []*benchClient, window time.Duration, kill func(), killAt time.Duration) runResult {
	var wg sync.WaitGroup
	gate := make(chan struct{})
	var t0 time.Time
	live := int32(len(clients))
	for _, c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate
			for time.Since(t0) < window {
				c.one(bc, t0)
			}
			atomic.AddInt32(&live, -1)
		}()
	}

	runtime.GC()
	if p := os.Getenv("BENCH_CPUPROFILE"); p != "" {
		f, err := os.Create(p)
		if err != nil {
			bc.b.Fatal(err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			bc.b.Fatal(err)
		}
	}
	cpu0 := processCPU()
	t0 = time.Now()
	close(gate)
	if kill != nil {
		time.Sleep(killAt - time.Since(t0))
		kill()
	}
	time.Sleep(window - time.Since(t0))
	res := runResult{startAt: t0, cpu: processCPU() - cpu0}
	pprof.StopCPUProfile()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(drainLimit):
		// Unfinished clients still own their records, so none are read.
		// The caller reports status=hang.
		res.hung = int(atomic.LoadInt32(&live))
		return res
	}
	res.drain = time.Since(t0) - window
	for _, c := range clients {
		res.recs = append(res.recs, c.recs...)
	}
	slices.SortFunc(res.recs, func(a, b opRec) int { return int(a.end - b.end) })
	return res
}

// processCPU returns user+system CPU time used by this process so far.
func processCPU() time.Duration {
	raw, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0
	}
	f := strings.Fields(string(raw[strings.LastIndexByte(string(raw), ')')+1:]))
	u, _ := strconv.Atoi(f[11])
	s, _ := strconv.Atoi(f[12])
	return time.Duration(u+s) * 10 * time.Millisecond // USER_HZ = 100
}

// verify checks the final state. dead lists killed servers as {group, index}.
//  1. Every audit key, read by a fresh Clerk, holds each acknowledged append
//     exactly once and in order.
//  2. Each live replica, asked directly, returns the same audit values, so no
//     replica diverged.
//  3. Every shared key is well formed.
//
// Message loss is switched off first; the writes being checked were made with
// it on.
func (bc *benchCluster) verify(clients []*benchClient, dead map[[2]int]bool) []string {
	for gi, g := range bc.groups {
		for si, s := range g.servers {
			if !dead[[2]int{gi, si}] {
				s.Setunreliable(false)
			}
		}
	}
	var mu sync.Mutex
	var errs []string
	fail := func(format string, a ...interface{}) {
		mu.Lock()
		defer mu.Unlock()
		errs = append(errs, fmt.Sprintf(format, a...))
	}
	for _, c := range clients {
		for _, e := range c.errs {
			fail("client %d: %s", c.id, e)
		}
	}

	var wg sync.WaitGroup
	for g := range bc.groups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := bc.clerk()
			for _, c := range clients {
				if got := ck.Get(c.audit[g]); got != c.expect[g] {
					fail("final Get(%s) = %.120q, want %.120q", c.audit[g], got, c.expect[g])
				}
			}
			for i := 0; i < benchKeys; i++ {
				if k := sharedKey(i); bc.groupOf(k) == g {
					if err := checkShared(ck.Get(k)); err != nil {
						fail("final Get(%s): %v", k, err)
					}
				}
			}
			for si := range bc.groups[g].servers {
				if dead[[2]int{g, si}] {
					continue
				}
				for _, c := range clients {
					args := GetArgs{c.audit[g], common.Nrand(), 0}
					var reply GetReply
					if !common.Call(bc.groups[g].ports[si], "ShardKV.Get", &args, &reply) {
						fail("replica %d/%d did not answer", g, si)
					} else if reply.Value != c.expect[g] {
						fail("replica %d/%d: %s = %.120q (%s), want %.120q", g, si, c.audit[g], reply.Value, reply.Err, c.expect[g])
					}
				}
			}
		}()
	}
	wg.Wait()
	return errs
}

func status(errs []string, hung int) (string, string) {
	if hung > 0 {
		return "hang", fmt.Sprintf("%d clients had not finished %v after the window", hung, drainLimit)
	}
	if len(errs) > 0 {
		return "wrong_result", fmt.Sprintf("%d problems; first: %s", len(errs), errs[0])
	}
	return "ok", ""
}

// quantile is the nearest-rank quantile of sorted durations.
func quantile(d []time.Duration, q float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	return d[max(0, int(math.Ceil(q*float64(len(d))))-1)]
}

func heapMB() float64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc) / (1 << 20)
}

// retained counts how many of the first n Paxos instances group g's servers[0]
// still holds in decided state. Paxos answers a Prepare for a decided instance
// with N_p = -1; for a forgotten one it creates a new empty instance. So this
// disturbs the log and has to be the last thing done to the cluster.
func (bc *benchCluster) retained(g, n int) int {
	held := 0
	c, err := rpc.Dial("unix", bc.groups[g].ports[0])
	if err != nil {
		return -1
	}
	defer c.Close()
	for seq := 0; seq < n; seq++ {
		var r paxos.PrepareReply
		if c.Call("Paxos.Prepare", &paxos.PrepareArgs{Seq: seq, N: 1, PeerID: 0, Done: -1}, &r) == nil && r.N_p == -1 {
			held++
		}
	}
	return held
}

func onlyOnce(b *testing.B) {
	if b.N != 1 {
		b.Fatal("each benchmark is one fixed-length run: use -benchtime=1x")
	}
}

// ---------------------------------------------------------------------------
// Benchmark 1: throughput and latency
// ---------------------------------------------------------------------------

func BenchmarkCluster(b *testing.B) {
	onlyOnce(b)
	nc := envInt("BENCH_CLIENTS", 16)
	window := time.Duration(envInt("BENCH_SECS", 20)) * time.Second
	unreliable := envInt("BENCH_UNRELIABLE", 0) == 1
	mode := "reliable"
	if unreliable {
		mode = "unreliable"
	}

	bc := startCluster(b, "bench", unreliable)
	defer bc.cleanup()
	clients := bc.makeClients(nc)
	bc.preload(clients)
	heap0 := heapMB()

	b.ResetTimer()
	res := bc.run(clients, window, nil, 0)
	b.StopTimer()

	heap1, gor := heapMB(), runtime.NumGoroutine()
	var errs []string
	audits, maxLen := 0, 0
	probed, held := 0, 0
	perGroup := make([]int, len(bc.groups))
	if res.hung == 0 {
		errs = bc.verify(clients, nil)
		for _, c := range clients {
			audits += c.nAudit
			maxLen = max(maxLen, c.maxLen)
		}
		for _, r := range res.recs {
			if r.end <= window {
				perGroup[r.group]++
			}
		}
		probed = perGroup[0]
		held = bc.retained(0, probed)
	}
	st, detail := status(errs, res.hung)

	var rows [][]string
	for _, sel := range []struct {
		name  string
		kinds []int
	}{
		{"all", []int{kGet, kPut, kAppend}}, {"Get", []int{kGet}},
		{"Put", []int{kPut}}, {"Append", []int{kAppend}}, {"Put+Append", []int{kPut, kAppend}},
	} {
		// Throughput counts completions inside the window. Latency covers every
		// op that started inside it, including the ones still in flight at the
		// end; leaving those out would favour short operations.
		var lat []time.Duration
		done, firstQ, lastQ := 0, 0, 0
		for _, r := range res.recs {
			if !slices.Contains(sel.kinds, r.kind) {
				continue
			}
			lat = append(lat, r.end-r.start)
			if r.end <= window {
				done++
				if r.end <= window/4 {
					firstQ++
				} else if r.end > window*3/4 {
					lastQ++
				}
			}
		}
		slices.Sort(lat)
		secs := window.Seconds()
		rows = append(rows, []string{
			fmt.Sprintf("%s-c%d", mode, nc), envStr("BENCH_REPEAT", "0"), st, detail,
			mode, it(nc), sel.name, f1(secs), it(done),
			f1(float64(done) / secs), it(len(lat)), ms(quantile(lat, 0.50)), ms(quantile(lat, 0.99)),
			ms(quantile(lat, 0)), ms(quantile(lat, 1)),
			f1(float64(firstQ) / (secs / 4)), f1(float64(lastQ) / (secs / 4)),
			it(runtime.GOMAXPROCS(0)), runtime.Version(), bc.shardsPerGroup(), joinInts(perGroup),
			it(audits), it(nc * len(bc.groups)), it(maxLen), it(probed), it(held),
			f1(heap0), f1(heap1), it(gor), f1(res.cpu.Seconds()), ms(res.drain),
			strconv.FormatInt(res.startAt.Unix(), 10),
		})
		if sel.name == "all" {
			b.ReportMetric(float64(done)/secs, "ops/s")
			b.ReportMetric(float64(quantile(lat, 0.50))/1e6, "p50-ms")
			b.ReportMetric(float64(quantile(lat, 0.99))/1e6, "p99-ms")
		}
	}
	b.ReportMetric(0, "ns/op") // one "op" is the whole run; ns/op would mislead
	writeRows(b, "throughput", rows)
	for _, e := range errs {
		b.Log(e)
	}
	if st != "ok" {
		b.Errorf("%s: %s", st, detail)
	}
}

// ---------------------------------------------------------------------------
// Benchmark 2: recovery from a killed server
// ---------------------------------------------------------------------------

const (
	recBin     = 100 * time.Millisecond // resolution of the timeline and of recovery_ms
	recWindow  = 500 * time.Millisecond
	recWindows = 6 // sustained for recWindows*recWindow = 3 s
	recWithin  = 0.90
)

// rate returns completions per second in [from, to). ends is sorted.
func rate(ends []time.Duration, from, to time.Duration) float64 {
	lo, _ := slices.BinarySearch(ends, from)
	hi, _ := slices.BinarySearch(ends, to)
	return float64(hi-lo) / (to - from).Seconds()
}

// longestGap returns the longest time in [from, to] without a completion and
// where it starts. The stretch from the last completion before from is cut at
// from, and the last one is cut at to.
func longestGap(ends []time.Duration, from, to time.Duration) (gap, at time.Duration) {
	prev := from
	for _, e := range append(slices.Clone(ends), to) {
		if e <= from {
			continue
		}
		e = min(e, to)
		if e-prev > gap {
			gap, at = e-prev, prev
		}
		prev = e
		if e == to {
			break
		}
	}
	return
}

// recoveryTime finds the first t >= kill, in recBin steps, such that the group's
// throughput over [t, t+500 ms) and over [t, t+3 s) are both at least 90% of its
// mean over the whole pre-kill period. It returns t-kill. Being faster than
// before counts as recovered.
func recoveryTime(ends []time.Duration, kill, window time.Duration) (time.Duration, bool) {
	want := recWithin * rate(ends, 0, kill)
	for t := kill; t+recWindow*recWindows <= window; t += recBin {
		if rate(ends, t, t+recWindow) >= want && rate(ends, t, t+recWindow*recWindows) >= want {
			return t - kill, true
		}
	}
	return 0, false
}

func BenchmarkRecovery(b *testing.B) {
	onlyOnce(b)
	nc := envInt("BENCH_CLIENTS", 16)
	window := time.Duration(envInt("BENCH_SECS", 30)) * time.Second
	killAt := time.Duration(envInt("BENCH_KILL_AT", 10)) * time.Second
	variant := envStr("BENCH_KILL", "first")
	const kg = 0
	victim := map[string]int{"first": 0, "other": 2, "control": -1}
	ks, ok := victim[variant]
	if !ok {
		b.Fatalf("BENCH_KILL=%q", variant)
	}

	bc := startCluster(b, "benchrec", false)
	defer bc.cleanup()
	clients := bc.makeClients(nc)
	bc.preload(clients)

	var killed time.Time
	dead := map[[2]int]bool{}
	b.ResetTimer()
	res := bc.run(clients, window, func() {
		killed = time.Now()
		if ks >= 0 {
			bc.groups[kg].servers[ks].kill()
			dead[[2]int{kg, ks}] = true
		}
	}, killAt)
	b.StopTimer()
	kill := killed.Sub(res.startAt)

	var errs []string
	audits := 0
	if res.hung == 0 {
		errs = bc.verify(clients, dead)
		for _, c := range clients {
			audits += c.nAudit
		}
	}
	st, detail := status(errs, res.hung)

	var ends []time.Duration
	allDone := 0
	var latPre, latPost, latSpan time.Duration
	inFlight := 0 // operations on the group that were running when the server died
	for _, r := range res.recs {
		if r.end <= window {
			allDone++
		}
		if r.group != kg {
			continue
		}
		ends = append(ends, r.end)
		if r.end <= kill {
			latPre = max(latPre, r.end-r.start)
		} else {
			latPost = max(latPost, r.end-r.start)
			if r.start <= kill {
				inFlight++
				latSpan = max(latSpan, r.end-r.start)
			}
		}
	}
	gapPre, _ := longestGap(ends, 0, kill)
	gapPost1, _ := longestGap(ends, kill, min(kill+time.Second, window))
	gapPost10, _ := longestGap(ends, kill, min(kill+killAt, window))
	gapPost, gapAt := longestGap(ends, kill, window)
	first := time.Duration(-1)
	if i, _ := slices.BinarySearch(ends, kill+1); i < len(ends) {
		first = ends[i] - kill
	}
	rec, recovered := recoveryTime(ends, kill, window)
	recS := ms(rec)
	if !recovered {
		recS = ""
	}

	config, rep := "kill-"+variant, envStr("BENCH_REPEAT", "0")
	if ks < 0 {
		config = "control"
	}
	writeRows(b, "recovery", [][]string{{
		config, rep, st, detail, it(nc), f1(window.Seconds()),
		strconv.FormatInt(bc.groups[kg].gid, 10), it(ks), ms(kill),
		it(len(ends)), f1(float64(allDone) / window.Seconds()),
		f1(rate(ends, 0, kill)), f1(rate(ends, kill, window)), f1(rate(ends, window-5*time.Second, window)),
		ms(gapPre), ms(gapPost1), ms(gapPost10), ms(gapPost), ms(gapAt - kill),
		ms(first), recS, strconv.FormatBool(recovered), ms(latPre), ms(latPost), it(inFlight), ms(latSpan),
		it(runtime.GOMAXPROCS(0)), runtime.Version(), bc.shardsPerGroup(),
		it(audits), it(nc * len(bc.groups)), strconv.FormatInt(res.startAt.Unix(), 10),
	}})

	var tl, ops [][]string
	bins := make([][]int, len(bc.groups))
	for g := range bins {
		bins[g] = make([]int, int(window/recBin))
	}
	for _, r := range res.recs {
		if i := int(r.end / recBin); i < len(bins[0]) {
			bins[r.group][i]++
		}
		ops = append(ops, []string{config, rep, strconv.FormatInt(bc.groups[r.group].gid, 10), kindNames[r.kind],
			strconv.FormatInt(r.start.Microseconds(), 10), strconv.FormatInt(r.end.Microseconds(), 10)})
	}
	for g := range bins {
		for i, n := range bins[g] {
			tl = append(tl, []string{config, rep, strconv.FormatInt(bc.groups[g].gid, 10), strconv.FormatBool(g == kg),
				it(i * int(recBin/time.Millisecond)), ms(kill), it(n)})
		}
	}
	writeRows(b, "recovery_timeline", tl)
	writeRows(b, "recovery_ops", ops)

	b.ReportMetric(0, "ns/op")
	b.ReportMetric(float64(gapPre)/1e6, "gap-before-ms")
	b.ReportMetric(float64(gapPost)/1e6, "gap-after-ms")
	b.ReportMetric(float64(rec)/1e6, "recovery-ms")
	for _, e := range errs {
		b.Log(e)
	}
	if st != "ok" {
		b.Errorf("%s: %s", st, detail)
	}
}

// ---------------------------------------------------------------------------
// Benchmark 3: how lossy is unreliable mode?
// ---------------------------------------------------------------------------

// rawCall is common.Call without its Println on failure.
func rawCall(srv, method string, args, reply interface{}) bool {
	c, err := rpc.Dial("unix", srv)
	if err != nil {
		return false
	}
	defer c.Close()
	return c.Call(method, args, reply) == nil
}

func BenchmarkLoss(b *testing.B) {
	onlyOnce(b)
	n := envInt("BENCH_PROBES", 20000)
	tc := setup(nil, "benchloss", true)
	defer tc.cleanup()
	srv := tc.groups[0].ports[0]

	probe := func(n int, call func(i int) bool) int {
		var failed int32
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := w; i < n; i += 8 {
					if !call(i) {
						atomic.AddInt32(&failed, 1)
					}
				}
			}()
		}
		wg.Wait()
		return int(failed)
	}
	pct := func(a, n int) float64 { return 100 * float64(a) / float64(n) }
	row := func(name string, n, failed int, reqDrop, repDrop string, rq, r1, r2 string) []string {
		p := float64(failed) / float64(n)
		// Wilson 95% interval, which stays sensible at 0 failures.
		z, fn := 1.96, float64(n)
		mid := (p + z*z/(2*fn)) / (1 + z*z/fn)
		half := z * math.Sqrt(p*(1-p)/fn+z*z/(4*fn*fn)) / (1 + z*z/fn)
		b.Logf("%s: %d of %d RPCs failed (%.2f%%) request-dropped=%s%% reply-dropped=%s%%", name, failed, n, 100*p, rq, r1)
		return []string{"unreliable", envStr("BENCH_REPEAT", "0"), "ok", "", name, it(n), it(failed),
			f1(100 * p), f1(100 * max(0, mid-half)), f1(100 * (mid + half)), reqDrop, rq, repDrop, r1, r2}
	}
	var rows [][]string

	// Paxos peer traffic: Paxos.Inform to a shardkv server. Whether the server
	// processed each one is checked afterwards, with loss off: a processed
	// Inform leaves the instance decided. No group has joined, so no other
	// Paxos traffic touches this group.
	failed := probe(n, func(i int) bool {
		var r paxos.InformReply
		return rawCall(srv, "Paxos.Inform", &paxos.InformArgs{Seq: i, PeerID: 1, Done: -1}, &r)
	})
	time.Sleep(200 * time.Millisecond) // let requests whose reply was cut finish
	tc.groups[0].servers[0].Setunreliable(false)
	var processed int32
	if probe(n, func(i int) bool {
		var r paxos.PrepareReply
		ok := rawCall(srv, "Paxos.Prepare", &paxos.PrepareArgs{Seq: i, N: 1, PeerID: 1, Done: -1}, &r)
		if r.N_p == -1 {
			atomic.AddInt32(&processed, 1)
		}
		return ok
	}) != 0 {
		b.Fatal("RPC failed with loss switched off")
	}
	tc.groups[0].servers[0].Setunreliable(true)
	reqDrop := n - int(processed)
	repDrop := failed - reqDrop
	rows = append(rows, row("paxos-peer Paxos.Inform to shardkv", n, failed, it(reqDrop), it(repDrop),
		f1(pct(reqDrop, n)), f1(pct(repDrop, n)), f1(pct(repDrop, int(processed)))))

	// ShardKV RPC. AssignShard for config 0 returns at once without Paxos.
	failed = probe(n, func(i int) bool {
		var r common.AssignReply
		return rawCall(srv, "ShardKV.AssignShard", &common.AssignArgs{}, &r)
	})
	rows = append(rows, row("ShardKV.AssignShard to shardkv", n, failed, "", "", "", "", ""))

	// The shard masters: setup() never makes them unreliable.
	nq := min(n, 300)
	failed = probe(nq, func(i int) bool {
		var r shardmaster.QueryReply
		return rawCall(tc.masterports[0], "ShardMaster.Query", &shardmaster.QueryArgs{Num: -1}, &r)
	})
	rows = append(rows, row("ShardMaster.Query to shard master", nq, failed, "", "", "", "", ""))
	writeRows(b, "loss", rows)
}
