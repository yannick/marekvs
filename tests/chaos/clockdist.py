#!/usr/bin/env python3
"""Clock-fault draws for the chaos harness, ported from Jepsen's
jepsen.nemesis.time generators (bump-gen-select / strobe-gen-select).

  bump    ±1.5^(6 + U[0,25)) ms: 11.4 ms .. 288 s, log-uniform (Jepsen calls
          it "exponentially distributed"), sign uniformly random.
  strobe  delta 2^(2 + U[0,16)) ms (4 ms .. 262 s), period 2^U[0,10) ms
          (1 ms .. 1 s), duration U[0,32) s.
  subset  a random non-empty subset of the nodes (Jepsen nonempty-subset).

Every draw takes an explicit integer seed, so the harness can log one seed
per run and replay it. Pure; self-tested with --test.

  clockdist.py bump <seed> [min_abs_ms]   -> "<ms>"
  clockdist.py strobe <seed> [max_dur_s]  -> "<delta_ms> <period_ms> <duration_s>"
  clockdist.py subset <n> <seed>          -> "<node> <node> ..."
"""
import random
import sys

BUMP_MIN_MS = 1.5 ** 6        # 11.39 ms
BUMP_MAX_MS = 1.5 ** 31       # 287 705 ms
STROBE_DELTA = (2 ** 2, 2 ** 18)   # ms
STROBE_PERIOD = (1, 2 ** 10)       # ms
STROBE_DURATION = 32               # s


def bump_ms(rng, min_abs_ms=0):
    """One Jepsen clock bump, in ms. With min_abs_ms, redraw until the
    magnitude reaches it (rejection keeps the distribution's shape above
    the floor)."""
    if min_abs_ms > BUMP_MAX_MS:
        raise ValueError("min_abs_ms above the largest possible bump")
    while True:
        sign = rng.choice((-1, 1))
        mag = int(1.5 ** (6 + rng.random() * 25))
        if mag >= min_abs_ms:
            return sign * mag


def strobe(rng, max_duration_s=STROBE_DURATION):
    """(delta_ms, period_ms, duration_s) — Jepsen strobe-gen. max_duration_s
    caps the duration for scenarios with a shorter load window."""
    delta = int(2 ** (2 + rng.random() * 16))
    period = int(2 ** (rng.random() * 10))
    duration = round(rng.random() * min(max_duration_s, STROBE_DURATION), 1)
    return delta, period, duration


def subset(rng, n):
    """A uniformly random non-empty subset of range(n), sorted."""
    while True:
        s = [i for i in range(n) if rng.random() < 0.5]
        if s:
            return s


def _test():
    rng = random.Random(1)
    draws = [bump_ms(rng) for _ in range(20000)]
    mags = [abs(d) for d in draws]
    assert min(mags) >= int(BUMP_MIN_MS) and max(mags) <= BUMP_MAX_MS, (min(mags), max(mags))
    # both signs, roughly balanced
    neg = sum(d < 0 for d in draws)
    assert 0.45 < neg / len(draws) < 0.55, neg
    # log-uniform: the exponent 6 + 25u is uniform, so each fifth of the log
    # range holds about a fifth of the draws
    import math
    buckets = [0] * 5
    for m in mags:
        e = math.log(m, 1.5) - 6
        buckets[min(4, int(e / 5))] += 1
    for b in buckets:
        assert 0.17 < b / len(mags) < 0.23, buckets
    # spans the range: sub-second and multi-minute bumps both occur
    assert any(m < 100 for m in mags) and any(m > 100_000 for m in mags)
    # the floor
    floored = [abs(bump_ms(rng, 2000)) for _ in range(2000)]
    assert min(floored) >= 2000
    # determinism per seed
    assert bump_ms(random.Random(42)) == bump_ms(random.Random(42))

    for _ in range(5000):
        d, p, t = strobe(rng)
        assert 4 <= d <= 2 ** 18 and 1 <= p <= 1024 and 0 <= t <= 32, (d, p, t)
        _, _, t = strobe(rng, 20)
        assert t <= 20
    for n in (3, 5, 7):
        seen = set()
        for _ in range(3000):
            s = subset(rng, n)
            assert s and all(0 <= x < n for x in s)
            seen.add(tuple(s))
        assert len(seen) == 2 ** n - 1, f"subset({n}) misses some subsets"
    print("clockdist.py self-test: OK (bump/strobe/subset match Jepsen's generators)")


if __name__ == "__main__":
    a = sys.argv[1:]
    if a == ["--test"]:
        _test()
    elif len(a) >= 2 and a[0] == "bump":
        print(bump_ms(random.Random(int(a[1])), float(a[2]) if len(a) > 2 else 0))
    elif len(a) >= 2 and a[0] == "strobe":
        d, p, t = strobe(random.Random(int(a[1])), float(a[2]) if len(a) > 2 else STROBE_DURATION)
        print(d, p, t)
    elif len(a) == 3 and a[0] == "subset":
        print(" ".join(map(str, subset(random.Random(int(a[2])), int(a[1])))))
    else:
        print(__doc__.split("\n\n")[-1], file=sys.stderr)
        sys.exit(1)
