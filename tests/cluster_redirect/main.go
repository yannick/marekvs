// cluster_redirect drives go-redis' ClusterClient against a running marekvs
// cluster to prove that MOVED redirects (docs/cluster-protocol.md) do what a
// real cluster client needs:
//
//  1. a client with a fresh slot map routes straight to the masters and is
//     never redirected;
//  2. a client with a stale slot map that identified itself as a cluster
//     client (READWRITE on every connection) is redirected on every command,
//     follows each MOVED, and reads back exactly what it wrote;
//  3. the same stale client that never identified itself is not redirected
//     and still gets every answer right, through read-through.
//
// Usage: cluster_redirect -resp 127.0.0.1:16379,... -metrics 127.0.0.1:19121,...
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const keys = 200

func main() {
	resp := flag.String("resp", "", "comma-separated RESP addresses")
	metrics := flag.String("metrics", "", "comma-separated metrics addresses (same order)")
	flag.Parse()
	addrs := strings.Split(*resp, ",")
	metricAddrs := strings.Split(*metrics, ",")
	if *resp == "" || len(addrs) != len(metricAddrs) {
		fail("need -resp and -metrics with the same number of addresses")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// --- 1. fresh map: discovered through CLUSTER SLOTS, no redirects ---
	fresh := redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs, MaxRedirects: 3})
	before := redirects(metricAddrs)
	roundTrip(ctx, fresh, "fresh")
	if d := redirects(metricAddrs) - before; d != 0 {
		fail("fresh slot map: %d redirects, want 0", d)
	}
	fmt.Println("fresh map: 0 redirects for", 2*keys, "commands")

	// The real map, then a stale one: every range assigned to a node that
	// does not own it (with N nodes and N-1 replicas there is exactly one).
	real, err := fresh.ClusterSlots(ctx).Result()
	if err != nil {
		fail("CLUSTER SLOTS: %v", err)
	}
	stale := make([]redis.ClusterSlot, 0, len(real))
	for _, r := range real {
		owners := map[string]bool{}
		for _, n := range r.Nodes {
			owners[n.Addr] = true
		}
		for _, a := range addrs {
			if !owners[a] {
				stale = append(stale, redis.ClusterSlot{
					Start: r.Start, End: r.End, Nodes: []redis.ClusterNode{{Addr: a}},
				})
				break
			}
		}
	}
	if len(stale) != len(real) {
		fail("could not build a stale map: some range is owned by every node")
	}
	fresh.Close()
	staleSlots := func(context.Context) ([]redis.ClusterSlot, error) { return stale, nil }

	// --- 2. stale map, identified cluster client: MOVED on every command ---
	identified := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        addrs,
		ClusterSlots: staleSlots,
		MaxRedirects: 3,
		OnConnect: func(ctx context.Context, cn *redis.Conn) error {
			return cn.ReadWrite(ctx).Err()
		},
	})
	before = redirects(metricAddrs)
	roundTrip(ctx, identified, "stale+identified")
	if d := redirects(metricAddrs) - before; d < 2*keys {
		fail("stale map: %d redirects for %d commands, want one each", d, 2*keys)
	} else {
		fmt.Printf("stale map, cluster client: %d redirects followed for %d commands\n", d, 2*keys)
	}
	identified.Close()

	// --- 3. stale map, never identified: no MOVED, read-through answers ---
	anonymous := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        addrs,
		ClusterSlots: staleSlots,
		MaxRedirects: 3,
	})
	before = redirects(metricAddrs)
	roundTrip(ctx, anonymous, "stale+anonymous")
	if d := redirects(metricAddrs) - before; d != 0 {
		fail("unidentified client: %d redirects, want 0", d)
	}
	fmt.Println("stale map, plain connections: 0 redirects, served by read-through")
	anonymous.Close()

	fmt.Println("cluster_redirect: OK")
}

// roundTrip writes `keys` keys and reads every one back.
func roundTrip(ctx context.Context, c *redis.ClusterClient, tag string) {
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("%s:%d", tag, i)
		if err := c.Set(ctx, k, k, 0).Err(); err != nil {
			fail("%s SET %s: %v", tag, k, err)
		}
	}
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("%s:%d", tag, i)
		v, err := c.Get(ctx, k).Result()
		if err != nil || v != k {
			fail("%s GET %s = %q, %v", tag, k, v, err)
		}
	}
}

// redirects sums marekvs_cluster_redirects_total over the nodes.
func redirects(metricAddrs []string) int {
	total := 0
	for _, a := range metricAddrs {
		res, err := http.Get("http://" + a + "/metrics")
		if err != nil {
			fail("metrics %s: %v", a, err)
		}
		sc := bufio.NewScanner(res.Body)
		for sc.Scan() {
			line := sc.Text()
			if v, ok := strings.CutPrefix(line, "marekvs_cluster_redirects_total "); ok {
				n, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
				if err != nil {
					fail("metrics %s: %q: %v", a, line, err)
				}
				total += int(n)
			}
		}
		res.Body.Close()
	}
	return total
}

func fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "FAIL: "+format+"\n", a...)
	os.Exit(1)
}
