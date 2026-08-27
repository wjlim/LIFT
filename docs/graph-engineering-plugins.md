---
title: "Graph Engineering — plugins/ Knowledge Graph"
subtitle: "Turning the LIFT plugin layer into a knowledge graph with graphify"
date: 2026-05-01
source: graphify-plugins-out/
---

# Graph Engineering — `plugins/` Knowledge Graph

> A write-up of turning the LIFT `plugins/` codebase into a knowledge graph via the **graphify** pipeline.
> Artifacts: `graphify-plugins-out/` (GRAPH_REPORT.md · graph.json · wiki/ with 41 docs)

---

## Slide 1 — Why Graph Engineering

- **Problem**: `plugins/` is the delivery layer — ~40 modules and 566 functions/classes entangled across SSH · FTP · AWS · GCP · Globus · LIMS · MultiQC. A plain file tree does not show "what depends on what."
- **Goal**: Convert code into **nodes (functions/classes/modules) + edges (calls/imports/dependencies)** to:
  - auto-identify the core abstractions (= most-connected nodes)
  - auto-cluster into cohesive subsystems (communities)
  - quantitatively surface documentation gaps and hidden coupling
- **Output**: a human-readable wiki + a machine-readable `graph.json` + an audit report, all in one pass.

---

## Slide 2 — The graphify Pipeline (6 stages)

```
 code (plugins/*.py)
      │
 ① Detect        scan files · classify (code/document/paper) · size check
      │
 ② AST Parse     deterministic structure extraction (imports / calls / contains)   ← 0 tokens
      │
 ③ Extract       entity/relation extraction → normalize nodes/edges
      │
 ④ Semantic      LLM-inferred edges (hidden dependencies, INFERRED)
      │
 ⑤ Analyze       community detection · cohesion · God nodes · bridges · questions
      │
 ⑥ Emit          graph.json · GRAPH_REPORT.md · wiki/ (community + God-node docs)
```

Core design: **deterministic first (AST), LLM inference only to reinforce.** Structural facts are locked down by parsing; the model fills in only the ambiguous semantic links.

---

## Slide 3 — Per-stage measured numbers (this run)

| Stage | Nodes | Edges | Tokens (in/out) | Notes |
|-------|-------|-------|------------------|-------|
| ① Detect | — | — | 0 | 45 files · **31,946 words** |
| ② AST Parse | 579 | 998 | 0 / 0 | `imports` / `calls` / `contains` |
| ③ Extract | 594 | 1,020 | 0 / 0 | normalized + expanded |
| ⑤ Analyze (final) | **566** | **743** | 0 / 0 | graph after dedup/merge |

- **Extraction confidence**: 98% `EXTRACTED` · 2% `INFERRED` (15 inferred edges, avg confidence 0.5)
- **Zero token cost** — this run completed on the deterministic AST path (reproducible at no cost).
- Detect warning: *"corpus ~32K words, fits in a single context — you may not need a graph"* → we built it anyway for the **clustering + centrality analysis value**.

---

## Slide 4 — God Nodes (core abstractions = most connected)

> Auto-ranked by node degree. These are the "load-bearing" points — break them and the system breaks.

| # | Node | Connections | Meaning |
|---|------|-------------|---------|
| 1 | `UserManagementError` | 14 | FTP user-management exception — referenced across all delivery paths |
| 2 | `FileTransferError` | 13 | Common transfer-failure exception |
| 3 | `deliver_ftp_for_order()` | 12 | FTP delivery entry point |
| 4 | `_ssh_exec()` | 11 | Shared SSH helper for every remote execution |
| 5 | `deliver_ftp_fast_lanes()` | 9 | flex-seq lane delivery |
| 6 | `deliver_aws_for_order()` | 8 | AWS S3 delivery |

**Takeaway**: two exception types and `_ssh_exec()` sit at the top → error handling and SSH execution are the **actual backbone** of this layer. This is the basis for prioritizing refactoring and testing.

---

## Slide 5 — Communities (automatic clustering)

566 nodes auto-partitioned into **30 communities**. Top examples:

| Community | Nodes | Cohesion |
|-----------|-------|----------|
| SFTP File Transfer Utilities | 48 | 0.07 |
| QC Task Callables | 38 | 0.05 |
| Delivery Verification | 32 | 0.07 |
| MultiQC Airflow Plugin | 30 | 0.07 |
| FTP Delivery Core | 29 | 0.13 |
| GCP / Globus / AWS Delivery | 24–27 | 0.09–0.12 |
| … (30 total) | | |

- **Cohesion** = internal connection density of a community. Lower = "grouped but loose → split candidate."
- Highest cohesion: `CRAM Cap Reads` 0.67 (independent, single-purpose) / lowest: `QC Task Callables` 0.05 → auto-generates a **module-split suggestion**.

---

## Slide 6 — Insights: what only the graph can answer

**① Hidden coupling (Surprising Connections, INFERRED)**
- `ValidationError` bridges `Schema Validation` ↔ `SFTP File Transfer Utilities` — a **bridge node** (betweenness 0.006); the two domains are subtly coupled via exceptions.
- Inferred edges `SFTPUploadError → UserManagementError / FileTransferError` → flagged for verification.

**② Knowledge gaps**
- **245 isolated nodes** (≤1 connection) — candidates for missing docs or genuinely unused code. Many in the Fast-seq Google Sheet family.

**③ Auto-generated questions** (raised by the graph)
- *"Should SFTP File Transfer Utilities be split into smaller modules?"* (cohesion 0.07)
- *"Are the 6 inferred edges on UserManagementError actually correct?"*

---

## Slide 7 — Artifacts & Operations

**Artifacts (`graphify-plugins-out/`)**
- `GRAPH_REPORT.md` — audit report (God nodes · communities · gaps · questions)
- `graph.json` — machine-readable (nodes/links/community labels)
- `wiki/index.md` + 41 docs — community articles + God-node details (`[[wikilink]]` cross-refs)
- `.graphify_*.json` — per-stage intermediates (detect/ast/extract/semantic/analysis) for reproducibility & incremental updates

**Operating rules (reflected in CLAUDE.md)**
- The `dag-plugin-sync` skill uses this graph as its **primary function-lookup source**.
- Update whenever a function moves in/out of `plugins/`:
  ```bash
  graphify plugins/ --update --output graphify-plugins-out/
  ```

---

## Slide 8 — Summary (one page)

- **Input**: `plugins/` — 45 files · 32K words
- **Pipeline**: Detect → AST → Extract → Semantic → Analyze → Emit (deterministic-first, 0 tokens)
- **Graph**: 566 nodes · 743 edges · 30 communities
- **Value**:
  1. Auto-identifies core abstractions (2 exception types + `_ssh_exec`)
  2. Auto-clusters subsystems + quantifies split candidates
  3. Surfaces hidden coupling & documentation gaps
  4. Reproducible code map for both LLMs and humans
- **Use**: single source of truth for architecture queries, onboarding, refactoring priorities, and `dag-plugin-sync` lookups.

---

*Generated from `graphify-plugins-out/` (GRAPH_REPORT.md, 2026-05-01) · graphify pipeline*
