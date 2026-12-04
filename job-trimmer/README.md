# gjg-job-trimmer

**The daily, off-Cloudflare fix for truncated job posts.**

© Asmahri Abderrahman 2026. All rights reserved. (This repository is public for CI; it is not an open-source license — the code ships as-is for the Global Job Grid project.)

The [Global Job Grid](https://www.globaljobgrid.com) admin dashboard already has a "Post integrity" engine: it scans every live job post for cut-off descriptions and fixes them — deterministically (cut back to the last complete sentence) or with AI. But it runs **inside a Cloudflare Pages Worker**: batches of 8 rows per request, a ~30-second wall, an 80-row window, CPU and subrequest budgets. Perfectly fine for a dozen rows; hopeless when the backlog is a thousand posts.

This repository is the **same engine, ported to Python, running on GitHub Actions** — no Workers limits, a 60-minute budget (v6.75.0: raised from 25 — the first full sweep used 17 of them while the table grows), retries with backoff, and a hard row cap you control. It talks straight to the **Supabase Postgres** the site reads (the site's reads are Supabase-first; your writes are the authoritative ones).

> **v6.75.0 honesty note (the round-2 audit):** the sync cycle mirrors *new rows* to D1, but **PATCHes to rows that already exist** — description
> trims, country repairs — live in Supabase only: D1 keeps the pre-repair bytes until a row is re-created. The D1-served surfaces (SB-unavailable
> fallback reads, the read-park recovery lanes) show the unrepaired text. A true SB→D1 update-mirror lane is future work; until then treat this
> repo's fixes as Supabase-authoritative, not dual-store.

```
once a day → scan live auto-scraped posts → find the cut-off ones →
fix them (sentence-boundary cut, or optional AI rewrite) →
preserve every original in job_revisions → report
```

## What it detects (ported verbatim from the site's engine)

Deliberately conservative — a false positive would rewrite a post that was already fine. One verdict per row, in this order:

| reason | signature |
|---|---|
| `empty` | no description at all |
| `title_only` | the "description" is just the job's own title |
| `code_artifact` | raw machine data instead of prose: JSON keys, `snake_case:` labels, code fences, literal `\n` escapes, `Keywords:` lines |
| `teaser_tail` | ends with "read more" / "apply now at" / "source:" glue |
| `ellipsis_end` | ends in `…` or `...` |
| `dangling_word` | the last line ends on a conjunction/preposition/comma — a cut mid-clause |
| `mid_sentence_cut` | ≥6 words in the last line, no terminal punctuation — the classic 2000-char cap slice |

A complete terminal bullet ("• Health insurance") is **not** flagged — list markers are peeled before judging.

## What it never touches

Two hard safety rails, enforced in the database query **and** re-checked per row in code:

- **Employer-published posts** (`posted_by` set) — human-authored work, never rewritten, exactly like the site's lane.
- **Hidden posts** (`hidden = 1`) — only what the public board shows.

Plus:

- **Every original is preserved once** in the `job_revisions` table (upsert — a later run can never overwrite the true original). To revert a row: `UPDATE jobs SET description = (SELECT orig_description FROM job_revisions WHERE job_id = jobs.id), rich = (SELECT orig_rich FROM job_revisions WHERE job_id = jobs.id) WHERE id = <N>;`
- **The adequacy floor**: a trim only applies when the survivor is ≥ `max(80, 40%)` of the original — a 2-word survivor is never stored.
- **`MAX_ROWS` cap** (default 15000 — the whole table) per run; the scan position persists in the **`trim_state`** table (schema.sql) and wraps to id 0 after the last row, so a capped run resumes exactly where it stopped and nothing goes permanently unseen. (v1.1.0: v1.0.0 restarted at id 0 every run, so with the old 3000 cap on an 11k-row table the rows past id 3000 were never scanned while the report claimed "the next run continues".)
- **`MAX_AI_PER_RUN` budget** (default 250) — mode=ai can never become an unbounded bill: rows past the budget are tallied `budget_exhausted`, fall back to the deterministic trim when safe, and are picked up by later runs.
- **`DRY_RUN=1`** assesses and reports exactly what *would* change, writes nothing — and never calls a model (v1.2.2), so a dry run spends zero AI budget.

## One deliberate deviation from the site engine

The site's trim treats a trailing `…` as terminal punctuation and writes the text back **unchanged** (a no-op fix). This tool strips the trailing ellipsis *before* the boundary cut, so `…Competitive salary, hybrid work…` actually gets fixed. Everything else is a faithful port.

## Where this lives

This is a lane of the **GlobalJobGrid-public** CI repo (the same doctrine
as `scraper/` and `sync/`): public repos get unlimited Actions minutes,
so the batch work that cannot fit a ~30s Cloudflare Workers request runs
here against the Supabase Postgres the site reads first.

## Setup (5 minutes, once)

1. **Add the secrets** (the GlobalJobGrid-public repo → Settings → Secrets and variables → Actions):
   - `SUPABASE_URL` — your project's REST base, e.g. `https://xxxx.supabase.co` (Supabase dashboard → Settings → API → Project URL).
   - `SUPABASE_SERVICE_KEY` — the `service_role` secret key (same dashboard page). This is the same authority the site's server uses; it bypasses RLS. Treat it like a production credential — it never appears in logs or the repo.
   - Optional (only for `MODE=ai`): `OPENAI_API_KEY`, and if you use an OpenAI-compatible provider (Groq, OpenRouter, DeepInfra, …) also `OPENAI_BASE_URL` and `AI_MODEL`.
2. **First run — dry**: Actions → *Daily trim* → *Run workflow* → tick **dry run**. Read the step summary: the reason table, what would be fixed, what would be skipped.
3. **Check `job_revisions` exists** in Supabase (the dry run's report notes it; if missing, run `schema.sql` once in the Supabase SQL editor — fixes work either way, but with the table you keep the audit trail).
4. **Real run**: *Run workflow* without the dry-run tick, then let the schedule take over: **03:37 UTC daily**.
5. **If you pick mode=ai**: the workflow FAILS FAST when NO provider is set (v1.1.0 — v1.0.0 silently degraded to trim and reported "ai 0" with no visible reason). The first `MAX_AI_PER_RUN` (default 250) rows get model fixes; the rest are tallied and picked up next run.
6. **No OpenAI key needed (v1.2.0)**: MODE=ai runs on the SCRAPER's own Workers-AI lane — the `CF_ACCOUNT_ID` + `CF_API_TOKEN` secrets the Scraper workflow already uses. Same model chain (`@cf/meta/llama-3.3-70b-instruct-fp8-fast` → `llama-4-scout` → `llama-3.2-3b`, 404/410 retires a model for the run, `CF_MODEL` pins the first). An explicit `OPENAI_API_KEY` still wins when both are set; the CF answers pass through the SAME sanitizer as OpenAI ones.

The battery (`python job-trimmer/test_trim.py`) runs as part of every workflow before touching data — the ported rules must stay green.

## The country repair lane (site v6.73.0's companion)

`fix_countries.py` (+ the manual *Repair job countries* workflow) fixes
the older live rows whose country is `Worldwide` while their location is
an exact country alias or city the site's own resolution maps to a real
country — the maps are GENERATED from the site's `COUNTRY_ALIASES` +
`CITY_TO_COUNTRY` (regenerate after future map changes). Exact matches
only; the default trigger is a dry run that lists every proposed fix.

## Configuration

All through environment variables (the workflow maps its inputs/secrets onto them):

| variable | default | meaning |
|---|---|---|
| `MODE` | `trim` | `trim` = deterministic cut (no AI keys needed). `ai` = rewrite via an OpenAI-compatible endpoint with the site's prompt + answer guards, falling back to trim. |
| `DRY_RUN` | `0` | `1` = report only, zero writes. |
| `MAX_ROWS` | `15000` | rows scanned per run (id order; position persists in `trim_state`, wraps after the last row). |
| `MAX_AI_PER_RUN` | `250` | model-call budget per run (mode=ai only). |
| `CF_ACCOUNT_ID`, `CF_API_TOKEN` | *(unset)* | the Workers-AI REST lane (v1.2.0) — the scraper's own secrets, no OpenAI key needed. |
| `CF_MODEL` | chain head | pins the first Workers-AI model (fallback chain behind it). |
| `FALLBACK_TO_TRIM` | `1` | in `ai` mode, apply the deterministic cut when the AI answer is rejected/unavailable. |
| `OPENAI_BASE_URL` | OpenAI | any chat-completions-compatible base URL. |
| `AI_MODEL` | `gpt-4o-mini` | model name for the provider. |

## The AI mode's answer guards (same as the site)

A model answer is rejected unless it: is ≥120 chars, contains no code/JSON/keyword-list artifacts, is not a shrinking rewrite (<60% of the original — relaxed for `code_artifact` rows whose junk is legitimately longer), is ≥88% Latin script (the board is English), carries no "Here is…" preamble, and ends on a complete sentence after the final boundary trim. Rejections fall back to trim (or are reported honestly).

## Costs & footprint

- **Trim mode: zero AI cost, ~2 requests per fixed row** (the audit upsert + the row patch). 1,000 rows ≈ a few minutes on a standard runner.
- **AI mode: one chat call per incomplete row** — with `gpt-4o-mini`-class models, a full 1,000-post backlog costs roughly a dollar; with Groq/OpenRouter free tiers it can be zero. You control the provider and the row cap.
- Public repository + `permissions: {}` in the workflow: the runner gets no GitHub token rights at all. Your database credentials live only in repo secrets.

## FAQ

**Why not just use the admin dashboard button?** It works, and stays for spot fixes — but it processes 8 rows per request behind a ~30s Workers wall. This is the 1,000-row-per-night lane.

**Will the site see the changes immediately?** The job detail modal reads the database live; board lists and cached counters refresh on their normal cadence (minutes, not hours). No cache purge is needed.

**What happens on a second run?** Fixed rows no longer match a truncation signature, so they are skipped — the run is idempotent. The audit table's upsert never overwrites the true original. The scan resumes at the `trim_state` cursor and wraps to id 0 after the last row, so every run sweeps the whole live table (or continues a capped sweep).

**Is it safe to run while the site is live?** Yes: writes are single-row `PATCH`es, the two safety rails (employer/hidden) are in the query itself, and every write is reversible from `job_revisions`.

## Files

```
trim_jobs.py                     the engine (stdlib + requests only)
test_trim.py                     the battery: 54 checks, runs before every job
fix_countries.py                 the one-shot country repair (generated maps)
schema.sql                       job_revisions + trim_state DDL (only if your DB lacks them)
requirements.txt                 requests
../.github/workflows/daily-trim.yml      the schedule (03:37 UTC) + dispatch
../.github/workflows/repair-countries.yml the manual country repair
```
