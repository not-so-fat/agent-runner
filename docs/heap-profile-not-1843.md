# NOT-1843 heap profile: retained sizes before and after the bounded-page fix

Measured 2026-12-30 with `scripts/heap-profile/driver.mjs` +
`scripts/heap-profile/analyze.py` on Node v22.23.5: an in-process dispatcher
with 5 jobs × 2,000 log events (~1.7 KB `event_json` each, VPS-shaped),
`seq` reaching 2,002 on job 0. "Before" is the pre-fix tree
(`29c01ef`, unbounded `#eventsAfter`); "after" is this branch. The same
prepared SQLite DB was copied per run so both sides read identical data.

## Method

`v8.getHeapSnapshot()` after a forced GC, in two modes:

- **peak** — 20 seq-0 `readEvents` calls, the last 5 results kept live in
  `globalThis.heldResults`. This retains the object graph one read builds,
  the same graph a status/events response holds in flight on the VPS.
- **settled** — 2,500 seq-0 reads (plus a `status` every 10th), every result
  dropped, snapshot after GC. This is what stays live at idle.

Retained size is computed from the snapshot's dominator tree (Cooper et al.
iterative algorithm over reverse postorder): an instance's retained size is
the self-size sum of its dominator subtree. A group's retained size is the
union over its *topmost* instances (instances not dominated by another
instance of the same group), so nested instances are not double-counted.
Self size alone understates domination badly here (see `object:Object`
below: 1.43 MB self vs 18.05 MB retained).

Retaining path (peak): `globalThis.heldResults → result → events (Array) →
event (Object) → payload (Object) → text (string)`. In the dispatcher the
same graph is built by `#eventsAfter` and held by the `readEvents`/`status`
result on its way to the caller/HTTP response. At ~2.6 reads/s the unbounded
graph (3.5 MB per read) churned through the allocator, which retained the
256 KB heap pages — RSS 1.2 GB within ~20 minutes on the VPS.

## Peak snapshot (5 read results held live)

| Group | Before: count | Before: self | Before: retained | After: count | After: self | After: retained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `string` | 36,774 | 17.99 MB | **17.99 MB** | 16,948 | 3.66 MB | **3.66 MB** |
| `object:Object` | 21,151 | 1.43 MB | **18.05 MB** | 3,131 | 0.19 MB | **2.31 MB** |
| `object:Array` | 402 | 0.01 MB | **17.57 MB** | 402 | 0.01 MB | **1.83 MB** |
| total snapshot self | 128,643 nodes | 25.17 MB | 25.17 MB | 81,772 nodes | 9.39 MB | 9.39 MB |

Largest single instances: before, the held-results array retained 13.98 MB
and one read result (`object:Object`) retained 3.495 MB — one unbounded
seq-0 read of 2,002 events. After, the held array retained 1.39 MB and one
result 0.347 MB — one bounded 200-event page. Baseline groups unrelated to
the read path (bytecode, script line ends) are unchanged on both sides.

## Settled snapshot (2,500 reads, none held, after GC)

| Group | Before: count | Before: self | Before: retained | After: count | After: self | After: retained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `string` | 20,500 | 5.29 MB | **5.29 MB** | 15,336 | 2.40 MB | **2.40 MB** |
| `object:Object` | 5,135 | 0.33 MB | **4.07 MB** | 1,531 | 0.08 MB | **0.92 MB** |
| `object:Array` | 398 | 0.01 MB | **3.59 MB** | — | — | — |
| total snapshot self | 78,774 nodes | 10.49 MB | 10.49 MB | 77,939 nodes | 8.07 MB | 8.07 MB |

Process measures at snapshot time: heapUsed after GC 9.4 MB before vs
7.2 MB after; RSS 175.1 MB before vs 116.8 MB after only 2,500 reads and
still climbing before (the regression test drives 10,000 reads and asserts
RSS < 300 MB and < 20 MB heapUsed growth between first and last quarter —
it fails on the pre-fix tree). Max events materialised by one seq-0 read:
2,002 before, 200 after.

Round-4 re-measurement (2026-12-30, same driver/analyzer, identical prepared
DB copied per run) reproduces the retained columns above within rounding —
peak, after: `string` retained 3.73 MB, `object:Object` retained 2.31 MB
(self 0.19 MB), `object:Array` retained 1.83 MB (self 0.01 MB); peak, before:
`string` retained 17.99 MB, `object:Object` retained 18.05 MB (self
1.43 MB), `object:Array` retained 17.57 MB (self 0.01 MB). The PR body's
"Heap profile" section must carry these retained (dominator) sizes, not
self sizes alone: self size understates what each retainer dominates
(`object:Object` before: 1.43 MB self vs 18.05 MB retained).

## Reproduce

```sh
# prepare identical DBs on a pre-fix checkout and on this branch, then:
node --expose-gc scripts/heap-profile/driver.mjs prepare <root> <db> 5 2000
node --expose-gc scripts/heap-profile/driver.mjs measure <root> <db-copy> peak <out.heapsnapshot> 20 5
node --expose-gc scripts/heap-profile/driver.mjs measure <root> <db-copy> settled <out.heapsnapshot> 2500 0
python3 scripts/heap-profile/analyze.py <out.heapsnapshot>
```
