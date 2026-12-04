# ©️ Asmahri Abderrahman 2026. All rights reserved.
"""DB parity sync (v6.64.15-public) — the GitHub-hosted heavy sync lane.

WHY THIS RUNS ON GITHUB, not the site's edge: the worker's own sync pass
(/api/cron?action=sb-sync) is real but constrained — a 60-second wall,
the 50-subrequest-per-invocation cap, and 50-row REST chunks. This script
runs the SAME parity logic (same flags, same conflict keys, same column
shapes) with no walls: direct Supabase REST + the Cloudflare D1 REST
batch endpoint (one HTTP call carries a whole statement batch — the
off-worker twin of env.DB.batch()).

WHAT IT DOES (jobs table only — users/comments/calls stay on the worker's
incremental lanes, they are cheap):
  A. SB -> D1 : rows with backed_up_to_d1 = false  -> INSERT OR IGNORE
                into D1 by url (FULL-COLUMN rows — the site's
                d1BackfillInsert doctrine), then flag them backed.
  B. D1 -> SB : rows with sb_synced = 0            -> upsert into SB by
                url (merge-duplicates), then flag sb_synced = 1.
Both directions are idempotent: the url is the conflict key everywhere,
so a re-run is a no-op merge. Flags are the checkpoint — a crash between
write and flag just means the next run re-pushes the same rows.

FLAG FORMS: Supabase's backed_up_to_d1 is boolean in the live schema but
integer-tolerant (older deploys); the script PROBES once per run (a PATCH
whose VALUE rides the body against an impossible id — zero rows touched)
and speaks the form the database accepts everywhere afterwards: the
select/flag filters (eq.0 vs eq.false) and every write value (1 vs true),
exactly like the site's sbBackedForm/sbBackedVal/sbBackedFalse helpers.
The probe value must ride the BODY, never the filter: '1' casts to
boolean fine in a WHERE, so a filter-side probe cannot tell the forms
apart (the live run's first failure mode).

URL SAFETY: row values never ride a query string raw. The A-direction
flags by SB id (integers, chunked at 500 — immune to the escaping class
that killed the first live run: a url containing '&' chopped the
in.() list and PostgREST answered PGRST100 'unexpected end of input'),
and the B-direction upsert carries rows in the POST body like every
site lane. The site's own builder quotes + percent-encodes any value it
must put in a filter (supabase.js sbFilters); this script simply never
needs to.

D1 QUOTA HONESTY: rows-read is accounted per DATABASE, not per caller —
this script does not reduce D1's daily read budget (the incremental
passes are ~250 rows each). What it adds is headroom: no subrequest wall,
no 60s clock, and one HTTP call per 250-statement batch.

STATUS: every run writes sync/status.json (last run, counts, verdicts,
per-direction latency). The README badge reads it. A run that finds zero
work on both sides answers "in_sync" and costs one covering-index probe
per direction.

THE OWED-READ INDEX: before the first B-lane read the script ensures
idx_jobs_sb_synced (the worker's v6.64.0 DDL, byte for byte) — the
2026-12-01 12:36 run proved it missing live (rows_read 10,604 for a
203-row batch = a full-table scan; the worker's ensure sits behind its
sb-sync skip guards and never fired). Best-effort: a rejected DDL logs
and continues; the owed read still works as the scan it was.

THE FULL-COLUMN DOCTRINE (v6.64.15, external-audit finding 1): the A-lane
must write EVERY jobs column the B-lane can merge back — views, flags,
hidden, posted_by, rich, comments_enabled included, exactly like the
site's d1BackfillInsert. This script was born with the LEAN shape
(d1MirrorInsert: counters zeroed, posted_by/rich/comments_enabled
dropped) while jobs.sb_synced still defaults 0 — so every fresh A-lane
row was immediately re-read by the B-lane (the flag is EARNED by a
verified push, never assumed) and its zeroed/default metadata was merged
BACK over the live Supabase row: view counts reset, moderation flags
cleared (hidden=0 unhides), employer-post state (posted_by, rich)
dropped, comments re-enabled. Full columns make the A->B round-trip the
no-op convergence the site designed instead of a data-destruction loop.

ENV (all REQUIRED for a live run; SYNC_DRY_RUN=1 skips every write):
  SUPABASE_URL          https://<project>.supabase.co
  SUPABASE_SERVICE_KEY  the service-role key (server-only; the Action
                        holds it as a repo SECRET — never printed)
  D1_ACCOUNT_ID         Cloudflare account id
  D1_DATABASE_ID        the D1 database uuid
  CF_D1_TOKEN           API token with D1 Write permission

REST shapes used:
  D1   POST {cf}/accounts/{a}/d1/database/{id}/query
       body {"batch":[{"sql":..., "params":[...]}...]}   (one HTTP call)
  SB   POST {sb}/rest/v1/jobs?on_conflict=url
       header Prefer: resolution=merge-duplicates
       GET  {sb}/rest/v1/jobs?select=...&backed_up_to_d1=eq.false&limit=N
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

BATCH = int(os.environ.get("SYNC_BATCH") or 250)   # rows per cycle, per direction
SB_TIMEOUT = 30
D1_TIMEOUT = 60
STATUS_PATH = Path(__file__).resolve().parent / "status.json"
UA = "Mozilla/5.0 (compatible; db-parity-sync/1.0)"

JOB_COLS = [
    "title", "company", "country", "category", "tags", "location",
    "description", "url", "views", "flags", "hidden", "posted_by",
    "rich", "comments_enabled", "created_at",
    "salary_min", "salary_max", "salary_currency", "salary_period",
    "salary_source", "salary_confidence",
]
# D1 INSERT (SB -> D1, fresh rows) — v6.64.15: FULL-COLUMN restore, the
# site's d1BackfillInsert doctrine (the lean d1MirrorInsert shape this
# script was born with zeroed views/flags/hidden and dropped
# posted_by/rich/comments_enabled — see THE FULL-COLUMN DOCTRINE above).
# Two statements, like the site: rows that carry a d1_id restore THAT id
# (stable /?job=<id> permalinks); rows without one take a fresh
# autoincrement id. 22 / 21 values — the 100-params-per-statement cap is
# respected (22 << 100).
D1_INSERT_WITH_ID = (
    "INSERT OR IGNORE INTO jobs (id, title, company, country, category, "
    "tags, location, description, url, views, flags, hidden, posted_by, "
    "rich, comments_enabled, created_at, salary_min, salary_max, "
    "salary_currency, salary_period, salary_source, salary_confidence) "
    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,COALESCE(?, CURRENT_TIMESTAMP),?,?,?,?,?,?)"
)
D1_INSERT_NO_ID = (
    "INSERT OR IGNORE INTO jobs (title, company, country, category, tags, "
    "location, description, url, views, flags, hidden, posted_by, rich, "
    "comments_enabled, created_at, salary_min, salary_max, salary_currency, "
    "salary_period, salary_source, salary_confidence) "
    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,COALESCE(?, CURRENT_TIMESTAMP),?,?,?,?,?,?)"
)


class SyncError(Exception):
    pass


def log(msg):
    print(msg, flush=True)


def sb_backed_false(form):
    """Filter-side false per the probed form (site's sbBackedFalse)."""
    return "0" if form == "int" else "false"


def sb_backed_val(form):
    """Write-side value per the probed form (site's sbBackedVal)."""
    return 1 if form == "int" else True


def http_json(method, url, body=None, headers=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("user-agent", UA)
    req.add_header("content-type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            parsed = json.loads(raw) if raw else None
            return r.status, parsed
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            parsed = json.loads(raw) if raw else None
        except Exception:
            parsed = {"raw": raw[:200].decode("utf-8", "replace")}
        return e.code, parsed


def iso_to_d1(iso):
    """Supabase timestamptz -> D1's 'YYYY-MM-DD HH:MM:SS' UTC form (the
    site's isoToD1). v6.64.15 (external-audit finding): a non-UTC offset
    used to pass through as its WALL CLOCK — 10:00+02:00 landed as
    '10:00:00' instead of 08:00 UTC. Every stamp now normalizes to UTC
    first; a naive stamp (no offset) is taken as UTC, like the site."""
    if not iso:
        return None
    try:
        dt = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def d1_to_iso(v):
    """D1 timestamp -> ISO 8601 UTC (site's sbIso)."""
    if not v:
        return None
    s = str(v)
    try:
        if len(s) == 19 and s[10] == " ":
            return s.replace(" ", "T") + "Z"
        return datetime.fromisoformat(s.replace("Z", "+00:00")) \
            .astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    except ValueError:
        return None


class Sync:
    def __init__(self):
        self.sb_url = (os.environ.get("SUPABASE_URL") or "").rstrip("/")
        self.sb_key = os.environ.get("SUPABASE_SERVICE_KEY") or ""
        self.cf_account = os.environ.get("D1_ACCOUNT_ID") or ""
        self.d1_db = os.environ.get("D1_DATABASE_ID") or ""
        self.d1_token = os.environ.get("CF_D1_TOKEN") or ""
        self.dry = os.environ.get("SYNC_DRY_RUN") == "1"
        self.status = {
            "ok": False, "at": None, "in_sync": False, "dry_run": self.dry,
            "sb_to_d1": {"fetched": 0, "written": 0, "flagged": 0},
            "d1_to_sb": {"fetched": 0, "written": 0, "flagged": 0},
            "rows_read": 0, "rows_written": 0, "errors": [], "duration_s": 0,
            # shields.io/endpoint shape — the README badge reads this file
            # directly (https://img.shields.io/endpoint?url=<raw status.json>);
            # the rich fields above ride along untouched.
            "schemaVersion": 1, "label": "db sync", "message": "pending",
            "color": "lightgrey",
        }
        self.sb_headers = {
            "apikey": self.sb_key, "authorization": "Bearer " + self.sb_key,
        }

    # ── Supabase REST ────────────────────────────────────────────────────
    def sb_select_unbacked(self, form):
        # v6.64.15 (external-audit finding 1): the metadata columns ride
        # the SELECT too — the A-lane writes FULL-COLUMN rows (see THE
        # FULL-COLUMN DOCTRINE in the module docstring), so views/flags/
        # hidden/posted_by/rich/comments_enabled must come out of Supabase
        # with the row. d1_id rides along for the original-id restore.
        q = (
            "id,d1_id,url,title,company,country,category,tags,location,"
            "description,views,flags,hidden,posted_by,rich,comments_enabled,"
            "created_at,salary_min,salary_max,salary_currency,salary_period,"
            "salary_source,salary_confidence"
        )
        url = (
            f"{self.sb_url}/rest/v1/jobs?select={q}"
            f"&backed_up_to_d1=eq.{sb_backed_false(form)}"
            f"&order=created_at.asc&limit={BATCH}"
        )
        code, body = http_json("GET", url, headers=self.sb_headers, timeout=SB_TIMEOUT)
        if code != 200:
            raise SyncError(f"sb_select_unbacked: HTTP {code} {str(body)[:120]}")
        return body or []

    def sb_backed_form(self):
        """Probe the boolean-vs-integer form of backed_up_to_d1 (site's sbBackedForm).

        The value rides the PATCH BODY, never the filter: in a WHERE,
        '1' casts to boolean fine ('1'::boolean is valid Postgres), so a
        boolean column would happily answer 'int'. In the body, JSON 1
        against a boolean column is a genuine 22P02 — the two forms are
        only distinguishable where the value gets WRITTEN."""
        for form in ("int", "bool"):
            val = 1 if form == "int" else True
            url = f"{self.sb_url}/rest/v1/jobs?id=eq.-1"
            # PATCH against an impossible id: zero rows touched either
            # way — the accepted form answers 204, the wrong one 22P02.
            code, body = http_json(
                "PATCH", url, body={"backed_up_to_d1": val},
                headers=self.sb_headers, timeout=SB_TIMEOUT,
            )
            if code in (200, 204):
                return form
        raise SyncError("sb_backed_form: both forms rejected (schema drift?)")

    def sb_flag_backed(self, ids, form):
        """Flag rows backed by SB id — never by url in the query string.

        The live 2026-12-01 failure: the in-list carried RAW urls, and a
        url containing '&' (or ',', ')' ) chopped the query string mid-
        list — PostgREST answered PGRST100 'unexpected end of input
        expecting "," or ")"' and the run died. The site's own lanes
        never put row values in a URL: its builder quotes + percent-
        encodes every in.() member (supabase.js sbFilters). Ids are
        integers — immune to the whole escaping class and ~12x shorter
        than the url list they replaced."""
        if self.dry:
            return len(ids)
        val = sb_backed_val(form)
        flagged = 0
        for i in range(0, len(ids), 500):
            chunk = ids[i:i + 500]
            url = (
                f"{self.sb_url}/rest/v1/jobs"
                f"?backed_up_to_d1=eq.{sb_backed_false(form)}"
                f"&id=in.({','.join(str(int(n)) for n in chunk)})"
            )
            code, body = http_json(
                "PATCH", url, body={"backed_up_to_d1": val},
                headers=self.sb_headers, timeout=SB_TIMEOUT,
            )
            if code not in (200, 204):
                raise SyncError(f"sb_flag_backed: HTTP {code} {str(body)[:120]}")
            flagged += len(chunk)
        return flagged

    def sb_upsert_jobs(self, rows, form):
        """Bulk upsert into Supabase by url (the D1->SB direction)."""
        if not rows or self.dry:
            return len(rows or [])
        url = f"{self.sb_url}/rest/v1/jobs?on_conflict=url"
        headers = dict(self.sb_headers)
        headers["prefer"] = "resolution=merge-duplicates"
        payload = [self.d1_row_to_sb(r, form) for r in rows]
        code, body = http_json(
            "POST", url, body=payload, headers=headers, timeout=SB_TIMEOUT
        )
        if code not in (200, 201):
            raise SyncError(f"sb_upsert_jobs: HTTP {code} {str(body)[:120]}")
        return len(payload)

    def d1_row_to_sb(self, r, form):
        return {
            "d1_id": int(r["id"]), "url": r["url"], "title": r["title"],
            "company": r["company"], "country": r.get("country") or None,
            "category": r.get("category") or "Other",
            "tags": r.get("tags") or None,
            "location": r.get("location") or None,
            "description": r.get("description") or None,
            "views": int(r.get("views") or 0), "flags": int(r.get("flags") or 0),
            "hidden": int(r.get("hidden") or 0),
            "posted_by": (int(r["posted_by"]) if r.get("posted_by") not in (None, "") else None),
            "rich": 1 if r.get("rich") else 0,
            "comments_enabled": (1 if r.get("comments_enabled") in (None, "") else (1 if r.get("comments_enabled") else 0)),
            # the form the live column speaks (int 1 / bool true) — the
            # hardcoded True 22P02'd on an integer-typed live column
            "backed_up_to_d1": sb_backed_val(form),
            "created_at": d1_to_iso(r.get("created_at")) or datetime.now(timezone.utc).isoformat(),
            "salary_min": r.get("salary_min"), "salary_max": r.get("salary_max"),
            "salary_currency": r.get("salary_currency"),
            "salary_period": r.get("salary_period"),
            "salary_source": r.get("salary_source"),
            "salary_confidence": r.get("salary_confidence"),
        }

    # ── Cloudflare D1 REST ───────────────────────────────────────────────
    def d1_query(self, batch):
        """One HTTP call, N statements — the REST twin of env.DB.batch()."""
        url = (
            f"https://api.cloudflare.com/client/v4/accounts/{self.cf_account}"
            f"/d1/database/{self.d1_db}/query"
        )
        headers = {"authorization": "Bearer " + self.d1_token}
        code, body = http_json(
            "POST", url, body={"batch": batch}, headers=headers, timeout=D1_TIMEOUT
        )
        if code != 200 or not (body or {}).get("success"):
            err = str((body or {}).get("errors") or body)[:160]
            raise SyncError(f"d1_query: HTTP {code} {err}")
        out = []
        for r in (body.get("result") or []):
            meta = (r or {}).get("meta") or {}
            self.status["rows_read"] += int(meta.get("rows_read") or 0)
            self.status["rows_written"] += int(meta.get("rows_written") or 0)
            out.append(r)
        return out

    def d1_fetch_owed(self):
        sql = (
            "SELECT id,url,title,company,country,category,tags,location,"
            "description,views,flags,hidden,posted_by,rich,comments_enabled,"
            "created_at,salary_min,salary_max,salary_currency,salary_period,"
            "salary_source,salary_confidence FROM jobs WHERE sb_synced=0 "
            "ORDER BY id DESC LIMIT ?"
        )
        res = self.d1_query([{"sql": sql, "params": [BATCH]}])
        return (res[0].get("results") or []) if res else []

    def d1_upsert_sb_rows(self, rows):
        """SB -> D1: one batch call, one full-column INSERT OR IGNORE per row
        (by url). v6.64.15 (external-audit finding 1) — the metadata rides
        (views/flags/hidden/posted_by/rich/comments_enabled, real values
        from Supabase) and a row carrying a d1_id restores THAT id (the
        site's d1BackfillInsert doctrine: stable /?job=<id> permalinks).
        The lean shape this replaced zeroed the counters and dropped the
        employer columns; with sb_synced defaulting 0 the B-lane then
        merged the zeros back over the live Supabase rows."""
        if not rows:
            return []
        if self.dry:
            return []
        stmts = []
        for r in rows:
            vals = [
                r.get("title") or "", r.get("company") or "",
                r.get("country") or "Worldwide", r.get("category") or "Other",
                r.get("tags") or "[]", r.get("location") or "",
                r.get("description") or "", r.get("url"),
                int(r.get("views") or 0), int(r.get("flags") or 0),
                int(r.get("hidden") or 0),
                (int(r["posted_by"]) if r.get("posted_by") not in (None, "") else None),
                (1 if r.get("rich") else 0),
                (1 if r.get("comments_enabled") in (None, "")
                 else (1 if r.get("comments_enabled") else 0)),
                iso_to_d1(r.get("created_at")),
                r.get("salary_min"), r.get("salary_max"),
                r.get("salary_currency"), r.get("salary_period"),
                r.get("salary_source"), r.get("salary_confidence"),
            ]
            if r.get("d1_id") not in (None, ""):
                stmts.append({"sql": D1_INSERT_WITH_ID,
                              "params": [int(r["d1_id"])] + vals})
            else:
                stmts.append({"sql": D1_INSERT_NO_ID, "params": vals})
        res = self.d1_query(stmts)
        # v2 — return the ids whose INSERT actually CHANGED rows. INSERT OR
        # IGNORE silently drops url-duplicates (fine — the row exists in
        # D1) AND id-collisions (a d1_id pointing at an id occupied by a
        # different url — the documented diverged-id-space case). The old
        # count-only return made the A-lane flag ALL fetched ids, so an
        # id-collision row was marked backed_up_to_d1 without ever landing
        # in D1: never retried, a silent one-sided mirror behind a green
        # "synced N" badge. stmts and res are statement-aligned (one
        # INSERT per row), so zip() gives the verdict per row.
        written_ids = []
        for r, out in zip(rows, res):
            try:
                if (out.get("meta") or {}).get("changes"):
                    written_ids.append(int(r["id"]))
            except (TypeError, ValueError, KeyError):
                continue
        return written_ids

    def ensure_sync_index(self):
        """Best-effort idx_jobs_sb_synced ensure (the v6.64.0 worker DDL).

        The 2026-12-01 12:36 run read rows_read=10,604 for a 203-row owed
        batch: the B-lane SELECT (WHERE sb_synced=0 ORDER BY id DESC) full-
        scanned the ~10.4k-row table — idx_jobs_sb_synced was MISSING live.
        The worker creates it inside its own sb-sync lane, which sits
        behind skip guards (read-park / subrequest wall) and had never
        reached the DDL; this script has no such guards, so it ensures the
        index (same DDL byte for byte) before the first owed read. The
        scan cost ~500k rows/day at the 48-run cadence — a tenth of the
        free 5M/day read budget spent finding zero rows. Best-effort BY
        DESIGN: a rejected DDL (read-only token, race with the worker)
        logs and continues — the owed read keeps working as the scan it
        was, and a sync that only reads must never die on an index."""
        if self.dry:
            return True
        ddl = ("CREATE INDEX IF NOT EXISTS idx_jobs_sb_synced "
               "ON jobs (sb_synced, id)")
        try:
            self.d1_query([{"sql": ddl}])
        except SyncError as e:
            log(f"note: sync index ensure skipped ({str(e)[:80]})")
        return True

    def d1_flag_synced(self, ids):
        if not ids:
            return 0
        if self.dry:
            return len(ids)
        # chunk the IN list to stay under the 100-params cap (95 ids + 0 slack)
        flagged = 0
        for i in range(0, len(ids), 95):
            chunk = ids[i:i + 95]
            ph = ",".join("?" * len(chunk))
            res = self.d1_query([{
                "sql": f"UPDATE jobs SET sb_synced=1 WHERE id IN ({ph})",
                "params": chunk,
            }])
            flagged += sum((r.get("meta") or {}).get("changes") or 0 for r in res)
        return flagged

    # ── the run ──────────────────────────────────────────────────────────
    def run(self):
        t0 = time.time()
        missing = [k for k in (
            "SUPABASE_URL", "SUPABASE_SERVICE_KEY", "D1_ACCOUNT_ID",
            "D1_DATABASE_ID", "CF_D1_TOKEN",
        ) if not getattr(self, {
            "SUPABASE_URL": "sb_url", "SUPABASE_SERVICE_KEY": "sb_key",
            "D1_ACCOUNT_ID": "cf_account", "D1_DATABASE_ID": "d1_db",
            "CF_D1_TOKEN": "d1_token",
        }[k])]
        if missing:
            raise SyncError("missing env: " + ", ".join(missing))
        log(f"db parity sync start (dry_run={self.dry}, batch={BATCH})")

        # A — Supabase -> D1 (unbacked rows)
        form = self.sb_backed_form()
        log(f"backed_up_to_d1 form: {form}")
        while True:
            rows = self.sb_select_unbacked(form)
            if not rows:
                self.status["sb_to_d1"]["done"] = True
                log("A sb->d1: no unbacked rows")
                break
            self.status["sb_to_d1"]["fetched"] += len(rows)
            written_ids = self.d1_upsert_sb_rows(rows)
            self.status["sb_to_d1"]["written"] += len(written_ids)
            # v2 — only the rows D1 actually wrote (an INSERT OR IGNORE
            # drop stays unflagged, so the next run retries it).
            self.sb_flag_backed(written_ids, form)
            self.status["sb_to_d1"]["flagged"] += len(written_ids)
            log(f"A sb->d1: {len(rows)} fetched, {len(written_ids)} inserted, flagged")
            if len(rows) < BATCH or self.dry:
                break

        # B — D1 -> Supabase (unsynced rows)
        if not self.dry:
            self.ensure_sync_index()
        while True:
            rows = self.d1_fetch_owed()
            if not rows:
                self.status["d1_to_sb"]["done"] = True
                log("B d1->sb: no owed rows")
                break
            self.status["d1_to_sb"]["fetched"] += len(rows)
            self.sb_upsert_jobs(rows, form)
            self.status["d1_to_sb"]["written"] += len(rows)
            self.d1_flag_synced([int(r["id"]) for r in rows])
            self.status["d1_to_sb"]["flagged"] += len(rows)
            log(f"B d1->sb: {len(rows)} fetched, upserted, flagged")
            if len(rows) < BATCH or self.dry:
                break

        self.status["at"] = datetime.now(timezone.utc).isoformat()
        self.status["ok"] = not self.status["errors"]
        self.status["in_sync"] = (
            self.status["sb_to_d1"]["fetched"] == 0
            and self.status["d1_to_sb"]["fetched"] == 0
        )
        self.status["duration_s"] = round(time.time() - t0, 2)
        self._badge()
        return self.status

    def _badge(self):
        n = self.status["sb_to_d1"]["fetched"] + self.status["d1_to_sb"]["fetched"]
        if self.status["errors"]:
            self.status.update(message="failed", color="red")
        elif self.status["dry_run"]:
            self.status.update(message="dry run", color="blue")
        elif self.status["in_sync"]:
            self.status.update(message="in sync", color="brightgreen")
        else:
            self.status.update(message=f"synced {n}", color="yellow")

    def write_status(self):
        STATUS_PATH.write_text(
            json.dumps(self.status, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )


def main():
    sync = Sync()
    try:
        sync.run()
    except SyncError as e:
        sync.status["errors"].append(str(e))
        sync.status["ok"] = False
        sync.status["at"] = datetime.now(timezone.utc).isoformat()
        sync._badge()
        log("SYNC FAILED: " + str(e))
    except Exception as e:  # noqa: BLE001 — the status beacon must still land
        sync.status["errors"].append("unexpected: " + str(e)[:120])
        sync.status["ok"] = False
        sync.status["at"] = datetime.now(timezone.utc).isoformat()
        sync._badge()
        log("SYNC CRASHED: " + str(e))
    sync.write_status()
    log(json.dumps(sync.status, sort_keys=True))
    # a failed sync must fail the Action step (the badge shows the verdict)
    return 1 if sync.status["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
