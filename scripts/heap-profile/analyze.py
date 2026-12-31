#!/usr/bin/env python3
"""Heap snapshot retained-size analyzer (NOT-1843; see docs/heap-profile-not-1843.md).
Usage: python3 scripts/heap-profile/analyze.py <snapshot.heapsnapshot> [topN]

Parses a V8 .heapsnapshot, computes immediate dominators with Cooper et al.'s
iterative algorithm over reverse postorder, then reports per (node type, name)
group: count, self size, and RETAINED size. Retained for a group is the union
of dominator subtrees of its topmost instances (instances not dominated by
another instance of the same group), i.e. bytes that become unreachable if
that group's instances are removed -- no double counting of nested instances.
Also reports the largest single-instance retained sizes overall.
"""
import json, sys
from collections import defaultdict

def main():
    path = sys.argv[1]
    topn = int(sys.argv[2]) if len(sys.argv) > 2 else 12
    with open(path) as f:
        snap = json.load(f)
    meta = snap["snapshot"]["meta"]
    nf = len(meta["node_fields"]); ef = len(meta["edge_fields"])
    node_types = meta["node_types"][0]
    nodes = snap["nodes"]; edges = snap["edges"]; strings = snap["strings"]
    n_nodes = snap["snapshot"]["node_count"]
    i_type = meta["node_fields"].index("type")
    i_name = meta["node_fields"].index("name")
    i_self = meta["node_fields"].index("self_size")
    i_ec = meta["node_fields"].index("edge_count")
    i_etype = meta["edge_fields"].index("type")
    i_ename = meta["edge_fields"].index("name_or_index")
    i_eto = meta["edge_fields"].index("to_node")
    # adjacency (successors) + labels + self sizes
    succ = [None] * n_nodes
    label = [None] * n_nodes
    selfsz = [0] * n_nodes
    e_off = 0
    for i in range(n_nodes):
        b = i * nf
        tname = node_types[nodes[b + i_type]]
        # Strings carry their content as the snapshot name; aggregate by type.
        label[i] = tname if tname in ("string", "sliced string") else tname + ":" + strings[nodes[b + i_name]][:80]
        selfsz[i] = nodes[b + i_self]
        ec = nodes[b + i_ec]
        lst = []
        for _ in range(ec):
            lst.append(edges[e_off + i_eto] // nf)
            e_off += ef
        succ[i] = lst
    total_self = sum(selfsz)
    # iterative DFS from root 0 -> postorder
    visited = bytearray(n_nodes)
    post = []
    stack = [(0, 0)]
    visited[0] = 1
    while stack:
        node, idx = stack[-1]
        if idx < len(succ[node]):
            stack[-1] = (node, idx + 1)
            nxt = succ[node][idx]
            if not visited[nxt]:
                visited[nxt] = 1
                stack.append((nxt, 0))
        else:
            post.append(node)
            stack.pop()
    rpo_index = {}
    order = post[::-1]  # reverse postorder (old ids)
    for r, old in enumerate(order):
        rpo_index[old] = r
    M = len(order)
    preds = [[] for _ in range(M)]
    for old in order:
        r = rpo_index[old]
        for s in succ[old]:
            if s in rpo_index:
                preds[rpo_index[s]].append(r)
    # Cooper iterative dominators (indices in RPO space; node 0 = root)
    idom = [-1] * M
    idom[0] = 0
    def intersect(a, b):
        while a != b:
            while a > b: a = idom[a]
            while b > a: b = idom[b]
        return a
    changed = True
    while changed:
        changed = False
        for r in range(1, M):
            ps = [p for p in preds[r] if idom[p] >= 0]
            if not ps: continue
            new = ps[0]
            for p in ps[1:]:
                new = intersect(p, new)
            if idom[r] != new:
                idom[r] = new; changed = True
    # dominator-tree children + subtree (retained) sizes: parent RPO < child RPO
    children = [[] for _ in range(M)]
    for r in range(1, M):
        if idom[r] >= 0: children[idom[r]].append(r)
    retained = [0] * M
    for r in range(M - 1, -1, -1):
        retained[r] += selfsz[order[r]]
        if r != 0 and idom[r] >= 0:
            retained[idom[r]] += retained[r]
    # groups: count, self, union retained (topmost instances), max instance
    groups = {}
    def grp(lbl):
        g = groups.get(lbl)
        if g is None: g = groups[lbl] = {"count":0,"self":0,"union":0,"maxinst":0,"top":[]}
        return g
    for old in order:
        g = grp(label[old]); g["count"] += 1; g["self"] += selfsz[old]
    # one dom-tree DFS tracking ancestor groups; topmost inherited per group
    stack = [(0, False)]
    onpath = defaultdict(int)
    while stack:
        r, exiting = stack.pop()
        lbl = label[order[r]]
        if exiting:
            onpath[lbl] -= 1; continue
        g = groups[lbl]
        if onpath[lbl] == 0:
            g["union"] += retained[r]
        if retained[r] > g["maxinst"]: g["maxinst"] = retained[r]
        onpath[lbl] += 1
        stack.append((r, True))
        for c in children[r]: stack.append((c, False))
    # largest single instances
    inst = sorted(range(M), key=lambda r: retained[r], reverse=True)[:topn]
    MB = 1024 * 1024
    out = {"file": path, "nodes": n_nodes, "reachable": M,
           "total_self_MB": round(total_self / MB, 2),
           "groups_by_union": [], "largest_instances": []}
    for lbl, g in sorted(groups.items(), key=lambda kv: kv[1]["union"], reverse=True)[:topn]:
        out["groups_by_union"].append({"group": lbl, "count": g["count"],
            "self_MB": round(g["self"]/MB,3), "retained_union_MB": round(g["union"]/MB,3),
            "max_instance_retained_MB": round(g["maxinst"]/MB,3)})
    for r in inst:
        out["largest_instances"].append({"group": label[order[r]], "id": nodes[order[r]*nf + meta["node_fields"].index("id")],
            "self_kB": round(selfsz[order[r]]/1024,1), "retained_MB": round(retained[r]/MB,3)})
    print(json.dumps(out, indent=1))

main()
