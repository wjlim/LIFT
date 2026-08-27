# Graphify + Claude Code Hooks Setup (repo-agnostic)

A step-by-step guide to install and configure the graphify knowledge graph and Claude Code hook integration in any repository.

---

## 1. Install graphify

```bash
python3 -m pip install --user graphify
```

graphify can be directly imported in the same Python environment as hooks.py; a separate interpreter configuration is not required.

---

## 2. Configure exclusions

Create a `.graphifyignore` file in your repository root directory to exclude large or irrelevant directories:

```
static/
graphify-out/
```

- `static/` — Airflow UI's JavaScript bundles (contains 6000+ minified symbols that pollute the graph)
- `graphify-out/` — graphify’s output directory (otherwise, wiki `.md` files would be processed as documentation nodes)

---

## 3. Initial full build

Run a full knowledge graph build (includes community detection via `cluster()`, this is slow — roughly 2 minutes):

```bash
cd /path/to/your/repo
python3 - <<'EOF'
from pathlib import Path
from graphify.detect import detect
from graphify.extract import extract
from graphify.build import build_from_json
from graphify.cluster import cluster
from graphify.export import to_json, to_wiki

watch_path = Path(".")
out = Path(__import__("os").environ.get("GRAPHIFY_OUT_DIR", str(watch_path / "graphify-out")))
out.mkdir(exist_ok=True)

detected = detect(watch_path)
code_files = [Path(f) for f in detected.get("files", {}).get("code", [])]
print(f"code files: {len(code_files)}")

result = extract(code_files)
G = build_from_json(result)
communities = cluster(G)
to_json(G, communities, str(out / "graph.json"))

# Generate wiki pages with community labels derived from source files
from collections import Counter
import re

def source_label(nodes):
    stems = []
    for n in nodes:
        if "::" in n:
            f = n.split("::")[0]
            stem = Path(f).stem
            stem = re.sub(r'_dag$|_plugin$|_operator$', '', stem)
            stems.append(stem)
    if not stems:
        return "community"
    label = Counter(stems).most_common(1)[0][0]
    return label.replace("_", " ").title()

labeled = {source_label(nodes): nodes for nodes in communities.values()}
to_wiki(G, labeled, str(out / "wiki"))
print(f"Done: {G.number_of_nodes()} nodes, {G.number_of_edges()} edges, {len(communities)} communities")
EOF
```

After rebuilding, clean up any obsolete wiki files:

```bash
find graphify-out/wiki -name "*.md" ! -name "index.md" -delete
python3 -c "
# re-run only to_wiki generation
import json
from pathlib import Path
from graphify.build import build_from_json
from graphify.export import to_wiki
# ... (reuse build above)
"
```

Alternatively, simply delete everything and rebuild from scratch as above.

---

## 4. Claude Code hooks wiring

Configure hooks in `.claude/settings.json`. Relevant sections:

```json
"hooks": {
  "PreToolUse": [
    {
      "matcher": "Glob|Grep",
      "hooks": [{ "type": "command", "command": "python3 .claude/hooks/scripts/hooks.py", "timeout": 5 }]
    },
    {
      "matcher": "Read",
      "hooks": [{ "type": "command", "command": "python3 .claude/hooks/scripts/hooks.py", "timeout": 5 }]
    }
  ],
  "PostToolUse": [
    {
      "matcher": "Edit|Write",
      "hooks": [{ "type": "command", "command": "python3 .claude/hooks/scripts/hooks.py", "timeout": 5, "async": true }]
    },
    {
      "matcher": "Bash",
      "hooks": [{ "type": "command", "command": "python3 .claude/hooks/scripts/hooks.py", "timeout": 10, "async": true }]
    }
  ]
}
```

---

## 5. Hook behavior (hooks.py)

All graphify-related logic is contained in `.claude/hooks/scripts/hooks.py`.

### Configuration knobs (for reuse)

The hook is designed to be copy-paste reusable across repos by configuring paths via environment variables:

- `CLAUDE_PROJECT_DIR`: repo root for hooks (defaults to current working directory)
- `GRAPHIFY_OUT_DIR`: graphify output directory (defaults to `${CLAUDE_PROJECT_DIR}/graphify-out`)
- `GRAPHIFY_WIKI_INDEX`: injected wiki index path (defaults to `${GRAPHIFY_OUT_DIR}/wiki/index.md`)
- `GRAPHIFY_GRAPH_JSON`: graph JSON path updated by incremental rebuild (defaults to `${GRAPHIFY_OUT_DIR}/graph.json`)

### PreToolUse — context injection

For every `Read`, `Glob`, or `Grep` tool call, the hook injects the file configured by `GRAPHIFY_WIKI_INDEX` (default: `graphify-out/wiki/index.md`) into the `additionalContext` parameter. This lets Claude see the community map before reading any other file and uses far fewer tokens than loading `graph.json` directly.

If the wiki index is missing, the hook skips the context injection without error.

### PostToolUse (Edit/Write) — incremental rebuild

Whenever a file is edited, `_trigger_graphify_rebuild()` launches a daemon thread to run `_do_graphify_rebuild()` within the same process (not a subprocess):

1. Load current community assignments from `graph.json` (node_id → community_id)
2. Run `detect()` → determine `detected['files']['code']` and `detected['files']['document']`
3. Run `extract()` and `build_from_json()` on code files — **do not call `cluster()`** (which is slow, 90+ seconds)
4. Map communities: keep community assignments for existing nodes, assign new nodes to the largest current community
5. Add documentation files (`.md`/`.txt`/`.rst`) as stub nodes (`doc::filepath`) to a persistent “docs” community
6. Write the updated `graph.json`

This incremental rebuild finishes in about 5 seconds, compared to over 90 seconds for a full (clustered) rebuild.

### PostToolUse (Bash) — rebuild when the filesystem is changed

If a Bash command contains keywords like `rm|mv|cp|touch|mkdir|rmdir|rsync|install|ln`, the same incremental rebuild process will run—unless the Bash command only affects files inside `graphify-out/`.
If you use a different output directory via `GRAPHIFY_OUT_DIR`, the hook will treat that directory as the output directory for skip/rebuild logic.

---

## 6. Troubleshooting

### `detect()` API mismatch

Different graphify versions can return different shapes from `detect()` (string keys vs enum-like keys). The hook includes a compatibility wrapper so it can handle either without crashing.

To check your graphify version:
```bash
python3 -c "import graphify; print(graphify.__version__)"
```

### Rebuild fails silently

graphify must be installed in the same Python environment as hooks.py:
```bash
python3 -c "from graphify.detect import detect; print('ok')"
```

If this fails, reinstall with `pip3 install graphify`.

### Wiki not updating

The fast (incremental) rebuild does not call `to_wiki()` — it only updates `graph.json`. To also refresh the wiki files, rerun the full build script in section 3.

### JS symbols still in wiki

If `static/` was indexed before you added `.graphifyignore`, outdated wiki files will persist (graphify only adds files, never deletes). To clean up:
```bash
find graphify-out/wiki -name "*.md" ! -name "index.md" -delete
```
Then rerun the full build.

---

## 7. File inventory

| File                                | Purpose                                                        |
|--------------------------------------|----------------------------------------------------------------|
| `graphify-out/graph.json`            | Full knowledge graph (nodes, edges, communities)               |
| `graphify-out/wiki/index.md`         | Community index — injected as pre-hook context                 |
| `graphify-out/wiki/*.md`             | Articles for each community                                    |
| `.graphifyignore`                    | Patterns to exclude (one path per line, relative to repo root) |
| `.claude/hooks/scripts/hooks.py`     | Hook entrypoint (logging, config, event dispatch)              |
| `.claude/hooks/utils/graphify.py`    | Graphify integration (context injection, incremental rebuild)  |
| `.claude/settings.json`              | Hook wiring configuration                                      |
