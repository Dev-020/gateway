---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: dashboard

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). Optional read-only monitoring page and JSON APIs with their own token.

## L2 Modules

No module units in this subsystem.

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/dashboard/mod.rs` | dashboard | Dashboard state, its token, `gateway dashboard` opener | 291 | tested by 1 | ⟳ Y3, ? |
| `src/dashboard/access.rs` | dashboard | Route guard: loopback Host, GET only, dashboard token | 197 | — + inline | ⟳ Y3, ? |
| `src/dashboard/api.rs` | dashboard | `/dashboard/api/{now,health,traffic}` read-only JSON | 677 | — + inline | ★ 3/18, ⟳ Y3 |
| `src/dashboard/index.rs` | dashboard | Bounded incremental index of the newest traffic records | 592 | — + inline | ? |
| `src/dashboard/live.rs` | dashboard | In-memory requests in flight, live attempts and recent failures | 486 | tested by 2 + inline | ? |
| `src/dashboard/page.rs` | dashboard | Serves the single-file page with a hash-pinned CSP | 140 | — + inline | ⟳ Y3, ? |
| `src/dashboard/dashboard.html` | dashboard | The monitoring page (HTML, CSS, JS), compiled into the binary | 1,899 | — | ⟳ Y3, ?, ⧉ B1 |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| dashboard/access.rs | api/mod.rs | imports | 1 | `src/dashboard/access.rs:12` | CONFIRMED | ⟳ Y3 |
| dashboard/access.rs | config.rs | calls, imports | 2 | `src/dashboard/access.rs:40` | CONFIRMED |  |
| dashboard/access.rs | dashboard/page.rs | calls, imports | 2 | `src/dashboard/access.rs:145` | CONFIRMED | ⟳ Y3 |
| dashboard/access.rs | secret.rs | imports | 1 | `src/dashboard/access.rs:13` | CONFIRMED |  |
| dashboard/api.rs | adapters/mod.rs | imports | 1 | `src/dashboard/api.rs:19` | CONFIRMED |  |
| dashboard/api.rs | api/mod.rs | imports | 1 | `src/dashboard/api.rs:20` | CONFIRMED | ⟳ Y3 |
| dashboard/api.rs | conversations.rs | calls | 1 | `src/dashboard/api.rs:110` | CONFIRMED |  |
| dashboard/api.rs | dashboard/access.rs | imports | 1 | `src/dashboard/api.rs:26` | CONFIRMED | ⟳ Y3 |
| dashboard/api.rs | dashboard/index.rs | calls, imports | 2 | `src/dashboard/api.rs:572` | CONFIRMED |  |
| dashboard/api.rs | dashboard/live.rs | reads | 1 | `src/dashboard/api.rs:77` | CONFIRMED |  |
| dashboard/api.rs | dashboard/mod.rs | imports | 1 | `src/dashboard/api.rs:26` | CONFIRMED | ⟳ Y3 |
| dashboard/api.rs | dashboard/page.rs | imports | 1 | `src/dashboard/api.rs:42` | CONFIRMED | ⟳ Y3 |
| dashboard/api.rs | keys.rs | calls, imports | 2 | `src/dashboard/api.rs:286` | CONFIRMED |  |
| dashboard/api.rs | passthrough.rs | calls | 1 | `src/dashboard/api.rs:281` | CONFIRMED |  |
| dashboard/api.rs | router.rs | calls | 1 | `src/dashboard/api.rs:123` | CONFIRMED |  |
| dashboard/api.rs | serve_log.rs | calls, imports | 2 | `src/dashboard/api.rs:431` | CONFIRMED |  |
| dashboard/api.rs | subscriptions/mod.rs | calls, imports | 2 | `src/dashboard/api.rs:214` | CONFIRMED |  |
| dashboard/api.rs | subscriptions/oauth.rs | calls | 1 | `src/dashboard/api.rs:211` | CONFIRMED |  |
| dashboard/api.rs | supervisor/job.rs | calls, imports | 2 | `src/dashboard/api.rs:299` | CONFIRMED |  |
| dashboard/api.rs | supervisor/mod.rs | calls | 1 | `src/dashboard/api.rs:95` | CONFIRMED |  |
| dashboard/api.rs | traffic/mod.rs | calls | 1 | `src/dashboard/api.rs:338` | CONFIRMED |  |
| dashboard/api.rs | traffic/redact.rs | calls, imports | 2 | `src/dashboard/api.rs:48` | CONFIRMED |  |
| dashboard/dashboard.html | dashboard/api.rs | sends | 1 | `src/dashboard/dashboard.html:388` | CONFIRMED | ⟳ Y3 |
| dashboard/index.rs | traffic/mod.rs | calls, imports | 2 | `src/dashboard/index.rs:164` | CONFIRMED |  |
| dashboard/live.rs | outcome.rs | calls, imports | 2 | `src/dashboard/live.rs:152` | CONFIRMED |  |
| dashboard/live.rs | traffic/redact.rs | imports | 1 | `src/dashboard/live.rs:207` | CONFIRMED |  |
| dashboard/mod.rs | config.rs | calls, imports | 2 | `src/dashboard/mod.rs:84` | CONFIRMED |  |
| dashboard/mod.rs | dashboard/api.rs | sends | 1 | `src/dashboard/mod.rs:241` | CONFIRMED | ⟳ Y3 |
| dashboard/mod.rs | dashboard/index.rs | calls, imports | 2 | `src/dashboard/mod.rs:190` | CONFIRMED |  |
| dashboard/mod.rs | dashboard/live.rs | calls, imports | 2 | `src/dashboard/mod.rs:188` | CONFIRMED |  |
| dashboard/mod.rs | outcome.rs | calls, imports | 2 | `src/dashboard/mod.rs:186` | CONFIRMED |  |
| dashboard/mod.rs | secret.rs | calls, imports | 2 | `src/dashboard/mod.rs:62` | CONFIRMED |  |
| dashboard/mod.rs | subscriptions/oauth.rs | calls, imports | 2 | `src/dashboard/mod.rs:101` | CONFIRMED |  |
| dashboard/mod.rs | supervisor/job.rs | calls, imports | 2 | `src/dashboard/mod.rs:290` | CONFIRMED |  |
| dashboard/page.rs | dashboard/dashboard.html | imports | 1 | `src/dashboard/page.rs:14` | CONFIRMED | ⟳ Y3 |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| dashboard/api.rs | api/mod.rs |
| dashboard/live.rs | api/chat.rs, conversations.rs, traffic/http.rs |
| dashboard/mod.rs | api/mod.rs, main.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| dashboard/mod.rs | X2 data folder: `gateway.lock` and `work/` private folders | reads | `src/dashboard/mod.rs:288` |
| dashboard/index.rs | X6 `<data>/traffic/YYYY-MM-DD.jsonl` | reads | `src/dashboard/index.rs:232` |
| dashboard/api.rs | X6 `<data>/traffic/YYYY-MM-DD.jsonl` | reads | `src/dashboard/api.rs:297` |
| dashboard/mod.rs | X7 `<data>/dashboard/token` | writes | `src/dashboard/mod.rs:92` |
