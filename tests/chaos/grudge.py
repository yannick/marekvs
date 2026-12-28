#!/usr/bin/env python3
"""Pure partition-topology (grudge) builders, ported from Jepsen's
jepsen.nemesis (complete-grudge / bridge / majorities-ring), exact for any
N >= 3.

A *grudge* is a map node -> set of nodes it must NOT talk to. The chaos
harness realizes it with symmetric iptables DROP rules on the mesh subnet,
so every grudge built here is symmetric (a cuts b <=> b cuts a). A node's
*view* is the set of nodes it can still reach directly, itself included.

Topologies:

  halves  Jepsen complete-grudge over bisect: two mutually-deaf halves,
          smaller half first.
  bridge  Jepsen bridge: bisect, then the first node of the second (larger)
          half keeps full connectivity to both halves. The bridge sees all
          N nodes; every other node sees its own half plus the bridge; the
          two halves without the bridge are disjoint and cut from each other.
  ring    Jepsen majorities-ring: every node sees a majority (N//2 + 1,
          itself included), no two nodes see the same set, and views are as
          small as the symmetric constraint allows. Jepsen builds the exact
          ring only for N <= 5 and a randomized degree-greedy graph above;
          here it is exact for every N:
            d = majority - 1 neighbours per node
            d even        circulant C_N(1..d/2): each node sees the window of
                          d/2 nodes on either side — exactly a majority.
            d odd, N even C_N(1..(d-1)/2, N/2): the window plus the antipodal
                          node — exactly a majority.
            d odd, N odd  N*d is odd, so no symmetric graph gives every node
                          exactly d neighbours (Jepsen: "Seven, however, does
                          not work so cleanly"). Window of (d-1)/2 plus chords
                          i <-> i + (N-1)/2 for i < (N-1)/2, and the one node
                          left unmatched joined to (N-3)/2: every node sees
                          exactly a majority except one that sees one more.

Node labels can be shuffled with a seed (Jepsen shuffles the ring), so a run
can vary which physical node plays which role while staying reproducible.

Emitted format (consumed by lib.sh): one line per directed cut "a b",
meaning node a drops traffic from/to node b. The harness applies both
directions, so emitting each unordered pair once would be enough; we emit
the full symmetric set for clarity and let iptables dedup.
"""
import random
import sys


def majority(n):
    """Jepsen util/majority: the smallest strict majority of n."""
    return n // 2 + 1


def complete_grudge(components):
    """Jepsen complete-grudge: given a partition of nodes into components,
    every node distrusts every node NOT in its own component."""
    allnodes = {n for c in components for n in c}
    grudge = {}
    for comp in components:
        cset = set(comp)
        for n in comp:
            grudge[n] = allnodes - cset
    return grudge


def bisect(nodes):
    """Jepsen bisect: cut a sequence in half, smaller half first."""
    nodes = list(nodes)
    h = len(nodes) // 2
    return [nodes[:h], nodes[h:]]


def _labels(n, seed=None):
    nodes = list(range(n))
    if seed is not None:
        random.Random(seed).shuffle(nodes)
    return nodes


def grudge_halves(n, seed=None):
    """Two mutually-deaf components."""
    if n < 2:
        raise ValueError("halves needs n >= 2")
    return complete_grudge(bisect(_labels(n, seed)))


def bridge_node(n, seed=None):
    """The node that keeps connectivity to both halves."""
    return bisect(_labels(n, seed))[1][0]


def grudge_bridge(n, seed=None):
    """Jepsen bridge: bisect into two halves; the first node of the second
    half (the bridge) snubs nobody and nobody snubs it. Requires n >= 3 so
    each side keeps at least one node besides the bridge."""
    if n < 3:
        raise ValueError("bridge needs n >= 3")
    left, right = bisect(_labels(n, seed))
    bridge = right[0]
    g = complete_grudge([left, right])
    g[bridge] = set()
    for node in g:
        g[node].discard(bridge)
    return g


def ring_edges(n):
    """Undirected 'can talk' edges of the exact majorities ring over 0..n-1
    (positions on the ring, before any label shuffle)."""
    if n < 3:
        raise ValueError("majorities-ring needs n >= 3")
    d = majority(n) - 1  # neighbours each node needs
    edges = set()

    def link(a, b):
        a, b = a % n, b % n
        if a != b:
            edges.add((min(a, b), max(a, b)))

    k = d // 2
    for i in range(n):
        for off in range(1, k + 1):
            link(i, i + off)
    if d % 2 == 1:
        if n % 2 == 0:
            for i in range(n // 2):
                link(i, i + n // 2)
        else:
            half = (n - 1) // 2
            for i in range(half):
                link(i, i + half)
            # node n-1 is the one left unmatched
            link(n - 1, (n - 3) // 2)
    return edges


def grudge_majorities_ring(n, seed=None):
    """Jepsen majorities-ring, exact for every n >= 3 (see module doc)."""
    pos = _labels(n, seed)  # ring position p holds node pos[p]
    edges = {(pos[a], pos[b]) for a, b in ring_edges(n)}
    seen = {v: {v} for v in range(n)}
    for a, b in edges:
        seen[a].add(b)
        seen[b].add(a)
    return {v: set(range(n)) - seen[v] for v in range(n)}


BUILDERS = {
    "halves": grudge_halves,
    "bridge": grudge_bridge,
    "ring": grudge_majorities_ring,
}


def views(grudge):
    """node -> the set of nodes it can reach directly, itself included."""
    nodes = set(grudge)
    return {v: nodes - grudge[v] for v in grudge}


def emit(grudge):
    lines = []
    for a in sorted(grudge):
        for b in sorted(grudge[a]):
            lines.append(f"{a} {b}")
    return "\n".join(lines)


def describe(topo, grudge):
    """One line per node: what it sees (for the run log)."""
    out = []
    for v, seen in sorted(views(grudge).items()):
        out.append(f"{topo}: node {v} sees {sorted(seen)}")
    return "\n".join(out)


# ── self-test ────────────────────────────────────────────────────────────
def _connected(grudge):
    """Whether the 'can talk' graph is connected."""
    up = views(grudge)
    start = next(iter(up))
    seen, stack = {start}, [start]
    while stack:
        x = stack.pop()
        for y in up[x]:
            if y not in seen:
                seen.add(y)
                stack.append(y)
    return len(seen) == len(up)


def _check_symmetric(g, what):
    assert set(g) == set(range(len(g))), f"{what}: wrong node set {sorted(g)}"
    for a in g:
        assert a not in g[a], f"{what}: node {a} cuts itself"
        for b in g[a]:
            assert a in g[b], f"{what}: asymmetric cut {a}-{b}"


def _check_halves(n, seed):
    g = grudge_halves(n, seed)
    _check_symmetric(g, f"halves({n})")
    left, right = bisect(_labels(n, seed))
    assert len(left) == n // 2 and len(right) == n - n // 2
    for v in left:
        assert views(g)[v] == set(left), f"halves({n}): {v}"
    for v in right:
        assert views(g)[v] == set(right), f"halves({n}): {v}"
    assert not _connected(g), f"halves({n}) should be split"


def _check_bridge(n, seed):
    what = f"bridge({n}, seed={seed})"
    g = grudge_bridge(n, seed)
    _check_symmetric(g, what)
    v = views(g)
    b = bridge_node(n, seed)
    left, right = bisect(_labels(n, seed))
    assert b == right[0], what
    # the bridge sees all; nobody cuts the bridge
    assert v[b] == set(range(n)), f"{what}: bridge sees {v[b]}"
    assert all(b not in g[x] for x in g), what
    # halves without the bridge: disjoint, non-empty, cut from each other
    a_side, b_side = set(left), set(right) - {b}
    assert a_side and b_side, f"{what}: an empty side"
    assert not (a_side & b_side), what
    assert a_side | b_side | {b} == set(range(n)), what
    for x in a_side:
        assert v[x] == a_side | {b}, f"{what}: node {x} sees {v[x]}"
        assert g[x] == b_side, what
    for x in b_side:
        assert v[x] == b_side | {b}, f"{what}: node {x} sees {v[x]}"
        assert g[x] == a_side, what
    assert _connected(g), f"{what}: disconnected"
    # the bridge is the only link: no node of one side sees the other side
    assert not any(y in v[x] for x in a_side for y in b_side), what


def _check_ring(n, seed):
    what = f"ring({n}, seed={seed})"
    g = grudge_majorities_ring(n, seed)
    _check_symmetric(g, what)
    v = views(g)
    m = majority(n)
    sizes = sorted(len(s) for s in v.values())
    # every node sees a majority (itself included)
    assert sizes[0] >= m, f"{what}: a node lacks a majority: {v}"
    # no two nodes see the same set
    assert len({frozenset(s) for s in v.values()}) == n, f"{what}: shared view {v}"
    # minimal: exactly a majority each, except one node seeing one more when
    # n*(m-1) is odd (no symmetric graph is (m-1)-regular then)
    extra = [x for x in v if len(v[x]) > m]
    if (n * (m - 1)) % 2 == 1:
        assert len(extra) == 1 and len(v[extra[0]]) == m + 1, f"{what}: {sizes}"
    else:
        assert not extra, f"{what}: views larger than a majority {sizes}"
    # nobody is isolated, the cluster stays connected, and for n >= 4 there
    # are real cuts (n = 3: two of the three nodes still cut each other)
    assert _connected(g), f"{what}: disconnected"
    assert any(g.values()), f"{what}: no cuts at all"
    # no node's view is the whole cluster except the forced extra node at n=3
    for x in v:
        if len(v[x]) == n:
            assert n == 3 and x in extra, f"{what}: node {x} sees everyone"


def _test():
    # known small cases, unshuffled
    g = grudge_halves(4)
    assert g[0] == {2, 3} and g[1] == {2, 3}, g
    assert g[2] == {0, 1} and g[3] == {0, 1}, g

    g = grudge_bridge(5)  # halves [0,1] | [2,3,4], bridge = 2 (Jepsen: first of second)
    assert bridge_node(5) == 2
    assert g[2] == set() and all(2 not in g[x] for x in g), g
    assert g[0] == {3, 4} and g[3] == {0, 1}, g

    g = grudge_majorities_ring(5)  # the classic 5-ring: i sees i-1, i, i+1
    for i in range(5):
        assert views(g)[i] == {(i - 1) % 5, i, (i + 1) % 5}, views(g)

    g = grudge_majorities_ring(7)  # m=4: six nodes see 4, one sees 5
    assert sorted(len(s) for s in views(g).values()) == [4] * 6 + [5], views(g)

    # properties for every N the harness could plausibly run, with and
    # without a label shuffle
    for n in range(3, 65):
        for seed in (None, 1, 7, 12345):
            _check_halves(n, seed)
            _check_bridge(n, seed)
            _check_ring(n, seed)
    # output format: symmetric directed pairs, one per line
    lines = emit(grudge_majorities_ring(7)).splitlines()
    pairs = {tuple(map(int, line.split())) for line in lines}
    assert all((b, a) in pairs for a, b in pairs)
    print("grudge.py self-test: OK (halves/bridge/ring exact for N = 3..64)")


def _usage():
    print("usage: grudge.py --test\n"
          "       grudge.py <halves|bridge|ring> <N> [seed]\n"
          "       grudge.py --describe <halves|bridge|ring> <N> [seed]",
          file=sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    args = sys.argv[1:]
    if args == ["--test"]:
        _test()
    elif len(args) >= 3 and args[0] == "--describe":
        topo, n = args[1], int(args[2])
        seed = int(args[3]) if len(args) > 3 else None
        print(describe(topo, BUILDERS[topo](n, seed)))
    elif len(args) >= 2 and args[0] in BUILDERS:
        topo, n = args[0], int(args[1])
        seed = int(args[2]) if len(args) > 2 else None
        print(emit(BUILDERS[topo](n, seed)))
    else:
        _usage()
