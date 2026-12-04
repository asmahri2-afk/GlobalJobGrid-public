#!/usr/bin/env python3
"""gjg-job-trimmer — trim_jobs.py (v1.0.0)

© Asmahri Abderrahman 2026. All rights reserved.

The daily, off-Cloudflare twin of GlobalJobGrid's admin "Post integrity"
engine (functions/api/_lib/revise.js, v6.23.x). The site's lane fixes
truncated job descriptions in batches of 8 inside a ~30s Workers request
— fine for a dozen rows, hopeless for a 1,000-post backlog. This script
runs the SAME detection rules and the SAME safety rails against the
Supabase Postgres the site reads, from a GitHub Actions runner with no
CPU/subrequest/time budget that matters.

Ported verbatim (same verdicts, same floors, same write contract):
  - assessDescription()   the conservative truncation signature classes
  - plainOf() / stripTags / hasCodeArtifact  the text projection + junk check
  - trimToCompleteSentence()  the deterministic cut-back fix
  - applyRevision()  job_revisions audit row FIRST (original preserved
    once, upsert), then the jobs.description swap (cap 2400, rich=0)
  - employer-published rows (posted_by set) and hidden rows are NEVER
    touched — the query filters them out and the loop re-checks

Modes:
  trim (default)  deterministic sentence-boundary cut, no AI, no keys
                  beyond the database. Floor: max(80, 40% of original).
  ai              OpenAI-compatible rewrite of the incomplete rows with
                  the site's prompt and answer guards, falling back to
                  trim (FALLBACK_TO_TRIM=1, the default).

Everything is configurable through environment variables (see README.md).
DRY_RUN=1 assesses and reports exactly what WOULD change, writes nothing —
and (v1.2.2) never calls a model: a dry run spends zero AI budget.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

try:
    import requests
except ImportError:  # pragma: no cover
    print("ERROR: the `requests` package is required — pip install -r requirements.txt", file=sys.stderr)
    raise

VERSION = "1.2.2"
REVISE_JOB_CAP = 2400           # plain-text storage cap, same as the site
PAGE_SIZE = 500                 # rows fetched per PostgREST page
DEFAULT_MAX_ROWS = 15000        # full-table per run (v1.1.0: the 3000 cap
                                # left everything past id 3000 unseen while
                                # the report claimed "the next run continues")
AI_TIMEOUT_S = 90               # per-request timeout for the AI provider
HTTP_TIMEOUT_S = 30             # per-request timeout for PostgREST
HTTP_RETRIES = 3                # retries on 429/5xx, exponential backoff

# v1.2.0 — the Workers-AI lane (scraper parity). Same env names as the
# scraper workflow (CF_ACCOUNT_ID / CF_API_TOKEN / CF_MODEL), so the CF
# secrets that already exist in the repo serve BOTH jobs; no OpenAI key
# is needed. Model chain + 404/410 dead-model retirement mirror the
# scraper's cf_polish (the 2026-11-24 kimi retirement incident).
CF_MODEL_CHAIN = [
    "@cf/meta/llama-3.3-70b-instruct-fp8-fast",
    "@cf/meta/llama-4-scout-17b-16e-instruct",
    "@cf/meta/llama-3.2-3b-instruct",
]
_dead_models: set = set()  # 410/404 answers — retired for this run

# ── the ported text projection (revise.js plainOf + text.js stripTags) ────

RICH_BR_RE = re.compile(r"<br\s*/?>", re.I)
RICH_BLOCK_RE = re.compile(r"</(?:p|div|li|h[1-6])>", re.I)
CTRL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
CR_RE = re.compile(r"\r")
SPACES_RE = re.compile(r"[ \t]+")
BLANK_RUN_RE = re.compile(r"\n{3,}")

SCRIPT_RE = re.compile(r"<script[\s\S]*?</script>", re.I)
STYLE_RE = re.compile(r"<style[\s\S]*?</style>", re.I)
TAG_TO_SPACE_RE = re.compile(r"<[^>]*>")  # applied by the linear walker below


def _strip_tags_linear(html: str) -> str:
    """The site's linear tag walker: every closed tag becomes one space,
    an unclosed '<' stays literal, '<>' is not a tag."""
    if "<" not in html:
        return html
    out = []
    i = 0
    n = len(html)
    while i < n:
        a = html.find("<", i)
        if a < 0:
            out.append(html[i:])
            break
        out.append(html[i:a])
        b = html.find(">", a + 1)
        if b < 0:
            out.append(html[a:])
            break
        if b == a + 1:  # '<>' — not a tag, like the regex
            out.append("<")
            i = a + 1
            continue
        out.append(" ")
        i = b + 1
    return "".join(out)


def _decode_entities(s: str) -> str:
    """HTML entity decoding via the stdlib (the site keeps a small table;
    html.unescape covers it and then some)."""
    import html

    return html.unescape(s)


def strip_tags(html: str) -> str:
    """Port of text.js stripTags: script/style blocks → space, <br> and
    block closers → newline, remaining tags → space, entities decoded,
    whitespace normalized. (The orphan-opener guard is folded in: the
    walker is linear either way, so pathological markup cannot blow up.)"""
    src = SCRIPT_RE.sub(" ", html or "")
    src = STYLE_RE.sub(" ", src)
    src = RICH_BR_RE.sub("\n", src)
    src = RICH_BLOCK_RE.sub("\n", src)
    out = _decode_entities(_strip_tags_linear(src))
    return SPACES_RE.sub(" ", BLANK_RUN_RE.sub("\n\n", out)).strip()


def plain_of(desc, rich) -> str:
    """Port of revise.js plainOf: rich rows keep block boundaries as
    breaks, then the plain-text projection with control-char scrub."""
    s = str(desc or "")
    if rich:
        s = RICH_BR_RE.sub("\n", s)
        s = RICH_BLOCK_RE.sub("\n\n", s)
    s = strip_tags(s)
    s = CTRL_CHARS_RE.sub(" ", s)
    s = CR_RE.sub("", s)
    s = SPACES_RE.sub(" ", s)
    return BLANK_RUN_RE.sub("\n\n", s).strip()


# ── the ported code-artifact check (text.js hasCodeArtifact) ──────────────

CODE_KEY_COLON_RE = re.compile(r'"[a-z][a-z0-9 _.\-]{0,40}"\s*:', re.I)
SNAKE_KEY_COLON_RE = re.compile(r"\b[a-z][a-z0-9]*(?:_[a-z0-9]+)+\s*:\s*\S", re.I)
FENCE_RE = re.compile(r"```")
JSON_OPENER_RE = re.compile(r"(?:^|\n)\s*(?:\{\s*\"|\[\s*\{)")
INLINE_OBJ_RE = re.compile(r"\{[^{}\n]{2,200}:[^{}\n]{0,200}\}")
ESCAPE_SEQ_RE = re.compile(r'\\n|\\t|\\"')
KEYWORD_LIST_RE = re.compile(r"\b(?:keywords?|tags?)\s*:\s*[a-z0-9 +#|/\-]*,", re.I)


def has_code_artifact(text: str) -> bool:
    t = str(text or "")
    if len(t) < 3:
        return False
    return bool(
        CODE_KEY_COLON_RE.search(t)
        or SNAKE_KEY_COLON_RE.search(t)
        or FENCE_RE.search(t)
        or ESCAPE_SEQ_RE.search(t)
        or KEYWORD_LIST_RE.search(t)
        or JSON_OPENER_RE.search(t)
        or INLINE_OBJ_RE.search(t)
    )


# ── the ported detection (revise.js assessDescription + tailLine) ─────────

BULLET_LEAD_RE = re.compile(r"^[-•*·–—]+\s*")
TEASER_TAIL_RE = re.compile(
    r"(?:read more|see more|learn more|view the full|full description|apply now at|apply at|source:)\s*[.….!]?$",
    re.I,
)
ELLIPSIS_END_RE = re.compile(r"(?:\.{3}|…)\s*$")
TERMINAL_PUNCT_RE = re.compile(r'[.!?:;"\'””\)\]]$')
DANGLING_LAST_RE = re.compile(r"[,;]$")
DANGLING_WORD_RE = re.compile(
    r"\b(and|or|with|to|for|the|a|an|of|in|on|by|our|your)\s*$", re.I
)


def tail_line(plain: str) -> str:
    """The last non-empty line with list markers peeled — a complete
    terminal bullet ('• Health insurance') is not read as a cut."""
    lines = str(plain or "").split("\n")
    for line in reversed(lines):
        t = line.strip()
        if t:
            return BULLET_LEAD_RE.sub("", t)
    return ""


def assess_description(raw, title="") -> dict:
    """The completeness verdict for one stored description.

    Returns {'complete': True} or {'complete': False, 'reason': ...}.
    Signature classes in evaluation order (deliberately conservative —
    a false positive sends a rewrite at a post that was already fine):
      empty | title_only | code_artifact | teaser_tail | ellipsis_end |
      dangling_word | mid_sentence_cut
    """
    t = str(raw or "").strip()
    if not t:
        return {"complete": False, "reason": "empty"}
    if title and t == str(title or "").strip():
        return {"complete": False, "reason": "title_only"}
    # The code/JSON artifact check precedes every prose-shape check:
    # junk can end on a brace the sentence heuristics would call complete.
    if has_code_artifact(t):
        return {"complete": False, "reason": "code_artifact"}
    if TEASER_TAIL_RE.search(t):
        return {"complete": False, "reason": "teaser_tail"}
    if ELLIPSIS_END_RE.search(t):
        return {"complete": False, "reason": "ellipsis_end"}
    tail = tail_line(t)
    last_char = tail[-1:] if tail else ""
    if TERMINAL_PUNCT_RE.search(last_char):
        return {"complete": True, "reason": None}
    if DANGLING_LAST_RE.search(last_char) or DANGLING_WORD_RE.search(tail):
        return {"complete": False, "reason": "dangling_word"}
    words = [w for w in re.split(r"\s+", tail) if w]
    if len(words) >= 6:
        return {"complete": False, "reason": "mid_sentence_cut"}
    return {"complete": True, "reason": None}


# ── the ported deterministic fix (revise.js trimToCompleteSentence) ───────

COMPLETE_END_RE = re.compile(r'[.!?…]["\')\]]?$')
SENTENCE_BOUNDARY_RE = re.compile(r'[.!?…]["\')\]]?(\s|$)')
TRAILING_ELLIPSIS_RE = re.compile(r"(?:\.{3}|…)\s*$")


def trim_to_complete_sentence(plain: str) -> str:
    """Cut back to the last complete sentence boundary. Returns '' when no
    boundary exists. A pure boundary cutter — adequacy floors are the
    caller's job (trim fixes gate on max(80, 40% of the original)).

    DELIBERATE DEVIATION from the site engine (documented in README): a
    trailing '…'/'...' is stripped BEFORE the boundary cut. The site's
    trim treats 'work…' as terminal punctuation and writes the text back
    unchanged (a no-op fix); this tool's one job is removing cut-off
    tails, so the ellipsis marker itself is the cut to remove."""
    t = TRAILING_ELLIPSIS_RE.sub("", str(plain or "").strip())
    if not t:
        return ""
    if COMPLETE_END_RE.search(t):
        return t
    boundaries = list(SENTENCE_BOUNDARY_RE.finditer(t))
    if not boundaries:
        return ""
    m = boundaries[-1]
    return t[: m.end()].strip()


def job_rich(job) -> bool:
    r = job.get("rich") if isinstance(job, dict) else None
    return bool(r) and str(r) != "0"


# ── the AI lane (optional): the site's prompt + answer guards ──────────────


def build_revise_prompt(job, plain, reason) -> str:
    junk = reason == "code_artifact"
    lines = [
        "You are a job-posting editor for GlobalJobGrid (a global jobs board: on-site, hybrid, remote, freelance and contract).",
        (
            "A listing description was stored as RAW MACHINE DATA (JSON keys, code fragments, keyword lists) instead of human prose. "
            "Rewrite it into a COMPLETE, coherent, self-contained job description written in natural English sentences."
            if junk
            else "A listing description was cut off / left incomplete by its source feed. "
            "Rewrite it into a COMPLETE, coherent, self-contained job description."
        ),
        "Rules:",
        "- Keep every fact present in the current text (duties, requirements, salary, location, benefits). Never invent salaries, deadlines, emails, links or requirements that are not there.",
        "- Complete the final cut-off sentence naturally from context. If the ending is unrecoverable, end at the last complete sentence instead.",
        '- ABSOLUTE RULE — PROSE ONLY: the output must never contain code, JSON, field names or keys (like "job_description":), snake_case labels, markup, HTML, markdown, bullet symbols, curly braces, brackets, backticks, key-value syntax, or "Keywords:"-style tag lines. If the current text contains any of these, it is feed junk — DISCARD the formatting entirely and write the content as plain natural sentences.',
        "- Plain text only: no HTML, no markdown, no bullet symbols, no headings. Short paragraphs separated by blank lines.",
        "- 120 to 400 words, clear natural English. Keep the company name unchanged.",
        "- Output ONLY the rewritten description text — no preamble, no quotes, no commentary.",
    ]
    if junk:
        lines.append(
            "IMPORTANT: the CURRENT DESCRIPTION below is machine junk, not a human text. "
            "Ignore its formatting and any field labels; reconstruct the listing from its readable fragments "
            "plus the title, company, category and location above."
        )
    lines += [
        "LISTING:",
        "Title: " + str(job.get("title") or "")[:120],
        "Company: " + str(job.get("company") or "")[:80],
        "Category: " + str(job.get("category") or "")[:40],
        "Location: " + str(job.get("location") or job.get("country") or "")[:90],
        "CURRENT (INCOMPLETE) DESCRIPTION:",
        str(plain or "")[:2400],
    ]
    return "\n".join(lines)


PREAMBLE_RE = re.compile(
    r"^(?:here is|here's|sure[,!]|certainly|as requested|i (?:have|'ve) rewritten)", re.I
)
NON_LATIN_RE = re.compile(r"[\u0370-\u1FFF\u2E80-\uFFFD]")


def latin_share_ok(text: str) -> bool:
    """The v6.16.2 doctrine: >12% non-Latin letters → not board English."""
    letters = re.sub(r"[^\w]", "", str(text or ""), flags=re.UNICODE)
    letters = re.sub(r"[0-9_]", "", letters)
    if len(letters) < 12:
        return True
    non_latin = len(NON_LATIN_RE.findall(letters))
    return non_latin / len(letters) <= 0.12


META_LABEL_LINE_RE = re.compile(r"^[A-Za-z][A-Za-z /_-]{0,24}:\s*$")


def sanitize_revision_output(raw, orig_len) -> dict:
    """Clean + validate a model answer. Rejects: too short, code/JSON
    artifacts, shrinking rewrites, non-Latin output, prompt echo, and
    anything still ending mid-sentence after the boundary trim."""
    t = strip_tags(str(raw or ""))
    t = t.strip()
    # light leading-meta peel (the site's stripLeadingMetaGlue subset):
    # drop leading label-only lines like 'Description:' before judging
    while True:
        first = t.split("\n", 1)[0].strip()
        if META_LABEL_LINE_RE.match(first):
            t = t.split("\n", 1)[1].strip() if "\n" in t else ""
            continue
        if first.startswith(('"', "'")) and t.rstrip().endswith(first[:1]) and t.count("\n") == 0:
            t = t.strip("\"'")  # a fully-quoted one-paragraph answer
            continue
        break
    if not t or len(t) < 120:
        return {"error": "too_short"}
    if has_code_artifact(t):
        return {"error": "code_in_output"}
    if orig_len and len(t) < orig_len * 0.6:
        return {"error": "shrank"}
    if not latin_share_ok(t):
        return {"error": "non_latin"}
    if PREAMBLE_RE.match(t):
        return {"error": "preamble"}
    trimmed = trim_to_complete_sentence(t)
    if not trimmed:
        return {"error": "no_sentence_boundary"}
    if len(trimmed) < 120:
        return {"error": "too_short"}
    return {"text": trimmed}


def revise_via_ai(job, plain, reason, cfg, session) -> dict:
    """v1.2.0 — provider dispatch: the explicit OpenAI-compatible key first,
    then the Workers-AI REST lane (the scraper's own CF_ACCOUNT_ID +
    CF_API_TOKEN pair — the repo secrets that already exist). Returns
    {'text': ...} or {'error': ...}; never raises past this boundary."""
    if cfg.get("ai_key"):
        return ai_complete(job, plain, reason, cfg, session)
    if cfg.get("cf_account") and cfg.get("cf_token"):
        return cf_complete(job, plain, reason, cfg, session)
    return {"error": "no_key"}


def cf_complete(job, plain, reason, cfg, session) -> dict:
    """Workers AI REST (api.cloudflare.com), the scraper's cf_polish lane:
    one POST per model in the chain, 404/410 retires the model for the
    rest of the run. The answer goes through the SAME sanitizer as the
    OpenAI lane — a llama rewrite is held to the identical guards."""
    chain = []
    for m in [cfg.get("cf_model")] + CF_MODEL_CHAIN:
        if m and m not in chain and m not in _dead_models:
            chain.append(m)
    if not chain:
        return {"error": "all_models_retired"}
    prompt = build_revise_prompt(job, plain, reason)
    calls = 0  # v1.2.1 — real model HTTP calls, for the budget tally
    for model in chain:
        calls += 1
        url = "%s/client/v4/accounts/%s/ai/run/%s" % (
            cfg.get("cf_base") or "https://api.cloudflare.com", cfg["cf_account"], model
        )
        try:
            r = session.post(
                url,
                headers={"Authorization": "Bearer " + cfg["cf_token"], "Content-Type": "application/json"},
                json={"messages": [{"role": "user", "content": prompt}]},
                timeout=AI_TIMEOUT_S,
            )
            if r.status_code in (404, 410):
                _dead_models.add(model)
                continue  # retired — try the next model in the chain
            if r.status_code == 429:
                return {"error": "rate_limited"}
            if r.status_code >= 400:
                return {"error": "http_%d" % r.status_code}
            data = r.json()
            result = data.get("result") or {}
            content = result.get("response") or "" if isinstance(result, dict) else ""
            if not content:
                return {"error": "empty_response"}
            # success — the SAME sanitizer as the OpenAI lane (the llama
            # answer is held to the identical guards), then stop: the
            # chain is for failures, not for retries over a good answer.
            # v1.2.1 — the answer names the model that produced it.
            out = sanitize_revision_output(content, 0 if reason == "code_artifact" else len(plain or ""))
            if out.get("text"):
                out["provider"] = model
                out["calls"] = calls
            return out
        except ValueError:  # r.json() on a non-JSON body
            return {"error": "bad_json"}
        except requests.RequestException:
            # scraper audit M32: the exception text embeds the REST URL (the
            # CF account id rides it) — never print it; the class is enough.
            return {"error": "request_failed"}
    return {"error": "all_models_retired", "calls": calls}


def ai_complete(job, plain, reason, cfg, session) -> dict:
    """One OpenAI-compatible chat call. Returns {'text': ...} or
    {'error': ...} — never raises past this boundary."""
    if not cfg.get("ai_key"):
        return {"error": "no_key"}
    # v1.2.1 — the answer carries the model that produced it (the audit
    # row's provider must not be a stale env default when the CF chain
    # answered) and the call count (the budget tallies MODEL CALLS, not
    # attempts — a 404-walking chain run can issue up to 4 calls per
    # row).
    out = _ai_complete_openai(job, plain, reason, cfg, session)
    if out.get("text"):
        out["provider"] = cfg.get("ai_model") or "gpt-4o-mini"
        out["calls"] = 1
    return out


def _ai_complete_openai(job, plain, reason, cfg, session) -> dict:
    base = cfg.get("ai_base") or "https://api.openai.com/v1"
    url = base.rstrip("/") + "/chat/completions"
    payload = {
        "model": cfg.get("ai_model") or "gpt-4o-mini",
        "messages": [{"role": "user", "content": build_revise_prompt(job, plain, reason)}],
        "temperature": 0.2,
    }
    headers = {"Authorization": "Bearer " + cfg["ai_key"], "Content-Type": "application/json"}
    try:
        r = session.post(url, json=payload, headers=headers, timeout=AI_TIMEOUT_S)
        if r.status_code == 429:
            return {"error": "rate_limited"}
        if r.status_code >= 400:
            return {"error": "http_%d" % r.status_code}
        data = r.json()
        choices = data.get("choices") or []
        content = ""
        for ch in choices:
            msg = ch.get("message") or {}
            content = msg.get("content") or ""
            if content:
                break
        if not content:
            return {"error": "empty_response"}
    except requests.RequestException as e:
        return {"error": "request_failed:%s" % type(e).__name__}
    return sanitize_revision_output(content, 0 if reason == "code_artifact" else len(plain or ""))


# ── the PostgREST data lane (the site's Supabase, REST) ────────────────────


class Postgrest:
    """Minimal PostgREST client over the service-role key (same authority
    the site's sbSelect/sbRun use). Retries 429/5xx with backoff."""

    def __init__(self, base: str, key: str, dry_run: bool = False):
        self.base = base.rstrip("/")
        self.key = key
        self.dry_run = dry_run
        self.session = requests.Session()
        self.session.headers.update(
            {"apikey": key, "Authorization": "Bearer " + key, "Content-Type": "application/json"}
        )

    def _url(self, table: str, params: dict) -> str:
        return self.base + "/rest/v1/" + table + "?" + "&".join(
            k + "=" + str(v) for k, v in params.items()
        )

    def get_rows(self, table: str, params: dict) -> list:
        url = self._url(table, params)
        last_exc = None
        for attempt in range(HTTP_RETRIES):
            try:
                r = self.session.get(url, timeout=HTTP_TIMEOUT_S)
                if r.status_code == 200:
                    return r.json() or []
                if r.status_code in (429, 500, 502, 503, 504):
                    last_exc = "HTTP %s" % r.status_code
                else:
                    raise RuntimeError("GET %s → HTTP %s: %s" % (table, r.status_code, r.text[:300]))
            except requests.RequestException as e:
                last_exc = type(e).__name__
            time.sleep(1.5 * (attempt + 1))
        raise RuntimeError("GET %s failed after %d tries (%s)" % (table, HTTP_RETRIES, last_exc))

    def insert_upsert(self, table: str, row: dict, unique: str) -> tuple:
        """INSERT with ignore-duplicates (the ON CONFLICT DO NOTHING port).
        Returns (http_status, dry_run_placeholder_is_0)."""
        url = self.base + "/rest/v1/" + table
        headers = {"Prefer": "resolution=ignore-duplicates,unique=%s" % unique}
        if self.dry_run:
            return 204, 0
        for attempt in range(HTTP_RETRIES):
            try:
                r = self.session.post(url, json=row, headers=headers, timeout=HTTP_TIMEOUT_S)
                if r.status_code in (200, 201, 204):
                    return r.status_code, 0
                if r.status_code == 409:
                    return 409, 0  # already preserved — the once-only contract holds
                if r.status_code in (429, 500, 502, 503, 504):
                    time.sleep(1.5 * (attempt + 1))
                    continue
                return r.status_code, 0
            except requests.RequestException:
                time.sleep(1.5 * (attempt + 1))
        return 0, 0

    def upsert_merge(self, table: str, row: dict, unique: str) -> int:
        """INSERT … ON CONFLICT DO UPDATE (Prefer resolution=merge-duplicates).
        Used by the durable scan cursor (trim_state) — the once-only
        contract of job_revisions does NOT apply there: the cursor row must
        UPDATE on every run. Returns the HTTP status (0 = network failure)."""
        url = self.base + "/rest/v1/" + table
        headers = {"Prefer": "resolution=merge-duplicates,unique=%s" % unique}
        if self.dry_run:
            return 204
        for attempt in range(HTTP_RETRIES):
            try:
                r = self.session.post(url, json=row, headers=headers, timeout=HTTP_TIMEOUT_S)
                if r.status_code in (200, 201, 204):
                    return r.status_code
                if r.status_code in (429, 500, 502, 503, 504):
                    time.sleep(1.5 * (attempt + 1))
                    continue
                return r.status_code
            except requests.RequestException:
                time.sleep(1.5 * (attempt + 1))
        return 0

    def patch_row(self, table: str, match: str, values: dict) -> int:
        """PATCH one row (id=eq.<id>). Returns the HTTP status (0 = network
        failure after retries)."""
        url = self.base + "/rest/v1/" + table + "?" + match
        if self.dry_run:
            return 204
        for attempt in range(HTTP_RETRIES):
            try:
                r = self.session.patch(url, json=values, timeout=HTTP_TIMEOUT_S)
                if r.status_code in (200, 204):
                    return r.status_code
                if r.status_code in (429, 500, 502, 503, 504):
                    time.sleep(1.5 * (attempt + 1))
                    continue
                return r.status_code
            except requests.RequestException:
                time.sleep(1.5 * (attempt + 1))
        return 0


# ── the runner ──────────────────────────────────────────────────────────────


@dataclass
class RunReport:
    started_at: float = field(default_factory=time.time)
    scanned: int = 0
    complete: int = 0
    incomplete: int = 0
    by_reason: dict = field(default_factory=dict)
    fixed: int = 0
    fixed_trim: int = 0
    fixed_ai: int = 0
    skipped_too_destructive: int = 0
    needs_ai: int = 0          # code_artifact rows under a trim-only run
    write_errors: int = 0
    ai_rejections: dict = field(default_factory=dict)
    samples_fixed: list = field(default_factory=list)
    samples_failed: list = field(default_factory=list)
    dry_run: bool = False
    mode: str = "trim"
    rows_touched_limit: bool = False
    # v1.1.0 — scan-position + AI-lane honesty fields:
    ai_configured: bool = False
    ai_provider: str = ""       # v1.2.0 — "openai:<model>" or "cf:<model>"
    ai_attempts: int = 0       # model calls actually attempted this run
    degraded: bool = False     # MODE=ai downgraded to trim (no key) — said loudly
    cursor_start: int = 0      # where this run resumed (trim_state)
    cursor_next: int = 0       # where the NEXT run resumes (0 = wrapped)
    wrapped: bool = False      # scan passed the last row → restart at id 0
    cursor_persisted: bool = True  # False when trim_state is missing → every run restarts at 0

    def summary_lines(self) -> list:
        dur = time.time() - self.started_at
        lines = [
            "gjg-job-trimmer v%s — run report (%s%s)"
            % (VERSION, self.mode, ", DRY RUN" if self.dry_run else ""),
            "=" * 64,
            "rows scanned (live, auto-scraped): %d" % self.scanned,
            "  complete:                     %d" % self.complete,
            "  incomplete:                   %d  %s" % (self.incomplete, dict_to_inline(self.by_reason)),
            "fixed:        %d  (trim %d / ai %d)" % (self.fixed, self.fixed_trim, self.fixed_ai),
            "skipped:      %d too-destructive, %d needs-AI" % (self.skipped_too_destructive, self.needs_ai),
            "write errors: %d" % self.write_errors,
            "scan:         resumed at id %d → next run starts at id %d%s"
            % (self.cursor_start, self.cursor_next, " (wrapped past the last row)" if self.wrapped else ""),
        ]
        if not self.cursor_persisted:
            lines.append(
                "WARNING: trim_state is missing in Supabase — the cursor cannot persist; every run"
            )
            lines.append(
                "         restarts at id 0. Run job-trimmer/schema.sql once (README §Files)."
            )
        if self.degraded:
            lines.append(
                "WARNING: MODE=ai without an AI provider (OPENAI_API_KEY, or the scraper's"
            )
            lines.append(
                "         CF_ACCOUNT_ID + CF_API_TOKEN pair) — this run DEGRADED to trim; the"
            )
            lines.append(
                "         AI-only rows (code_artifact) and too-destructive rows stay unfixed until a provider is set."
            )
        if self.ai_rejections:
            lines.append("AI rejections: %s" % dict_to_inline(self.ai_rejections))
        if self.ai_attempts:
            lines.append("AI attempts:   %d" % self.ai_attempts)
        if self.rows_touched_limit:
            lines.append("NOTE: hit the MAX_ROWS cap — more rows remain; the next run continues (idempotent).")
        lines.append("duration:     %.1fs" % dur)
        return lines


def dict_to_inline(d: dict) -> str:
    if not d:
        return ""
    return "(" + ", ".join("%s=%d" % (k, v) for k, v in sorted(d.items(), key=lambda kv: -kv[1])) + ")"


def env_bool(name: str, default: bool = False) -> bool:
    v = os.environ.get(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def env_int(name: str, default: int) -> int:
    try:
        v = int(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default
    return max(1, v)


def load_cfg() -> dict:
    mode = os.environ.get("MODE", "trim").strip().lower()
    return {
        "supabase_url": os.environ.get("SUPABASE_URL", "").strip().rstrip("/"),
        "supabase_key": os.environ.get("SUPABASE_SERVICE_KEY", "").strip(),
        "mode": "ai" if mode == "ai" else "trim",
        "dry_run": env_bool("DRY_RUN", False),
        "max_rows": env_int("MAX_ROWS", DEFAULT_MAX_ROWS),
        "fallback_to_trim": env_bool("FALLBACK_TO_TRIM", True),
        "ai_key": os.environ.get("OPENAI_API_KEY", "").strip(),
        "ai_base": os.environ.get("OPENAI_BASE_URL", "https://api.openai.com/v1").strip().rstrip("/"),
        "ai_model": os.environ.get("AI_MODEL", "gpt-4o-mini").strip(),
        # v1.2.0 — the Workers-AI lane, same env names as the scraper:
        "cf_account": os.environ.get("CF_ACCOUNT_ID", "").strip(),
        "cf_token": os.environ.get("CF_API_TOKEN", "").strip(),
        "cf_model": os.environ.get("CF_MODEL", "").strip(),
        # test/self-hosted-gateway knob; production never sets it
        "cf_base": os.environ.get("CF_BASE_URL", "https://api.cloudflare.com").strip().rstrip("/"),
        # v1.1.0 — hard cap on model calls per run (an unbounded ai run
        # against thousands of code_artifact rows is a bill, not a fix).
        # Rows past the budget fall to the trim fallback / next run.
        "max_ai_per_run": env_int("MAX_AI_PER_RUN", 250),
    }


def ai_provider_name(cfg: dict) -> str:
    """The human-readable lane the run will use: an explicit OpenAI-
    compatible key wins, then Workers AI (the scraper's CF pair)."""
    if cfg.get("ai_key"):
        return "openai:" + (cfg.get("ai_model") or "gpt-4o-mini")
    if cfg.get("cf_account") and cfg.get("cf_token"):
        return "cf:" + (cfg.get("cf_model") or CF_MODEL_CHAIN[0])
    return ""


def apply_revision(pg: Postgrest, job: dict, new_text: str, mode: str, provider=None, report: RunReport = None) -> dict:
    """Port of revise.js applyRevision: the original is preserved ONCE in
    job_revisions (upsert — a second campaign never overwrites the true
    original), then description is swapped in-isolate and rich cleared."""
    if not new_text or len(new_text) < 40:
        return {"error": "empty_revision"}
    orig = str(job.get("description") or "")
    rich = 1 if job_rich(job) else 0
    rev_row = {
        "job_id": int(job["id"]),
        "orig_description": orig,
        "orig_rich": rich,
        "mode": mode,
        "provider": (str(provider)[:40] if provider else None),
        "revised_at": int(time.time() * 1000),
    }
    st, _ = pg.insert_upsert("job_revisions", rev_row, unique="job_id")
    if st not in (200, 201, 204, 409, 404):
        # best-effort, exactly like the site: the fix itself must not die
        # on the audit row — but count it so the report is honest.
        if report is not None:
            report.write_errors += 1
    elif st == 404 and report is not None:
        print(
            "  NOTE: job_revisions is missing in Supabase — run schema.sql once "
            "(see README); fixes continue WITHOUT the audit trail.",
            file=sys.stderr,
        )
    # v1.2.1 — sentence-safe cap: the sanitizer guarantees a sentence
    # boundary but no length ceiling, so a verbose rewrite longer than
    # REVISE_JOB_CAP got sliced mid-sentence here — and the NEXT run
    # re-flagged the row mid_sentence_cut and re-spent an AI budget on
    # it (a churn loop). Trim at the last complete sentence instead.
    capped = new_text[:REVISE_JOB_CAP]
    if len(new_text) > REVISE_JOB_CAP:
        capped = trim_to_complete_sentence(capped) or capped
    patch = pg.patch_row("jobs", "id=eq.%d" % int(job["id"]), {"description": capped, "rich": 0})
    if patch not in (200, 204):
        return {"error": "update_failed_http_%s" % patch}
    return {"ok": True, "len_before": len(plain_of(orig, rich)), "len_after": len(new_text)}


def main() -> int:
    cfg = load_cfg()
    report = RunReport(dry_run=cfg["dry_run"], mode=cfg["mode"])

    if not cfg["supabase_url"] or not cfg["supabase_key"]:
        print(
            "ERROR: SUPABASE_URL and SUPABASE_SERVICE_KEY are required "
            "(GitHub repo → Settings → Secrets and variables → Actions).",
            file=sys.stderr,
        )
        return 1
    if cfg["mode"] == "ai" and not (cfg["ai_key"] or (cfg["cf_account"] and cfg["cf_token"])):
        # v1.1.0 — say it loudly AND reflect it in the report: the old
        # run printed one NOTE line, kept reporting mode='ai' in every
        # summary, and silently executed the trim path — 'ai 0' with no
        # visible reason.
        # v1.2.0 — an OpenAI key is no longer the only lane: the scraper's
        # own CF_ACCOUNT_ID + CF_API_TOKEN pair now counts as configured.
        print(
            "WARNING: MODE=ai without any AI provider (no OPENAI_API_KEY and no\n"
            "         CF_ACCOUNT_ID + CF_API_TOKEN pair) — degrading to trim mode.\n"
            "         code_artifact rows and too-destructive rows will stay unfixed\n"
            "         until a provider secret is set (the CF_* pair already exists\n"
            "         for the scraper: Settings → Secrets and variables → Actions).",
            file=sys.stderr,
        )
        if not cfg["fallback_to_trim"]:
            print("ERROR: MODE=ai, no provider, FALLBACK_TO_TRIM=0 — nothing to do.", file=sys.stderr)
            return 1
        cfg["mode"] = "trim"
        report.mode = "trim (degraded from ai — no AI provider configured)"
        report.degraded = True
    report.ai_configured = bool(cfg["ai_key"] or (cfg["cf_account"] and cfg["cf_token"]))
    report.ai_provider = ai_provider_name(cfg)

    pg = Postgrest(cfg["supabase_url"], cfg["supabase_key"], dry_run=cfg["dry_run"])
    session = requests.Session()

    # ── scan: page through live, auto-scraped rows in id order ──────────
    # The query itself carries the two hard safety rails: hidden=0 (only
    # what the board shows) and posted_by IS NULL (employer posts are
    # human-authored work and are NEVER rewritten).
    #
    # v1.1.0 — the durable cursor: every pre-v1.1.0 run restarted at id 0
    # and stopped at MAX_ROWS, so with a 3k cap on an 11k-row table the
    # rows past id 3000 were NEVER scanned while the report claimed "the
    # next run continues". The position now persists in trim_state
    # (schema.sql) and wraps to 0 after the last row — the daily run
    # sweeps the whole table, then starts over.
    cursor = 0
    try:
        state = pg.get_rows("trim_state", {"select": "k,last_id", "k": "eq.cursor", "limit": 1})
        if state:
            cursor = int(state[0].get("last_id") or 0)
    except RuntimeError:
        report.cursor_persisted = False  # missing table → restart at 0, say so
    report.cursor_start = cursor
    rows_seen = 0
    print("scanning (page size %d, cap %d%s)…" % (PAGE_SIZE, cfg["max_rows"], ", DRY RUN" if cfg["dry_run"] else ""))
    while rows_seen < cfg["max_rows"]:
        params = {
            "select": "id,title,company,country,category,location,description,rich,posted_by",
            "hidden": "eq.0",
            "posted_by": "is.null",
            "id": "gt.%d" % cursor,
            "order": "id.asc",
            "limit": PAGE_SIZE,
        }
        try:
            rows = pg.get_rows("jobs", params)
        except RuntimeError as e:
            print("ERROR: cannot read jobs — %s" % e, file=sys.stderr)
            return 1
        if not rows:
            break
        rows_seen += len(rows)
        cursor = int(rows[-1].get("id") or cursor)

        for r in rows:
            report.scanned += 1
            # belt-and-braces re-check of the query's own rails
            if r.get("posted_by") is not None:
                continue
            rid = r.get("id")
            if rid is None:
                continue
            plain = plain_of(r.get("description"), job_rich(r))
            verdict = assess_description(plain, r.get("title"))
            if verdict["complete"]:
                report.complete += 1
                continue
            report.incomplete += 1
            reason = verdict["reason"]
            report.by_reason[reason] = report.by_reason.get(reason, 0) + 1

            title = str(r.get("title") or "")[:80]

            if cfg["mode"] == "trim":
                if reason == "code_artifact":
                    # machine junk, not prose: a sentence cut cannot clean it
                    report.needs_ai += 1
                    if len(report.samples_failed) < 12:
                        report.samples_failed.append({"id": rid, "title": title, "error": "code_artifact_needs_ai"})
                    continue
                t = trim_to_complete_sentence(plain)
                if not t or len(t) < max(80, len(plain) * 0.4):
                    report.skipped_too_destructive += 1
                    if len(report.samples_failed) < 12:
                        report.samples_failed.append({"id": rid, "title": title, "error": "trim_too_destructive"})
                    continue
                res = apply_revision(pg, r, t, mode="trim", report=report)
                if res.get("ok"):
                    report.fixed += 1
                    report.fixed_trim += 1
                    if len(report.samples_fixed) < 12:
                        report.samples_fixed.append(
                            {"id": rid, "title": title, "mode": "trim", "len_before": res["len_before"], "len_after": res["len_after"]}
                        )
                else:
                    report.write_errors += 1
                    if len(report.samples_failed) < 12:
                        report.samples_failed.append({"id": rid, "title": title, "error": res.get("error")})
                continue

            # mode 'ai' — v1.1.0: the budget gate. Past MAX_AI_PER_RUN the
            # row takes the SAME path as any other AI rejection (tallied,
            # trim fallback when safe, next run continues past the cursor),
            # so an unbounded ai run can never become an unbounded bill.
            if report.ai_attempts >= cfg["max_ai_per_run"]:
                ai = {"error": "budget_exhausted"}
            elif cfg["dry_run"]:
                # v1.2.2 — a DRY RUN never spends model budget. The write
                # path is a no-op placeholder in dry-run anyway, so calling
                # the model would bill real tokens (CF or OpenAI) for rows
                # that can never be written. The row is tallied as an
                # ai_rejection 'dry_run' and the deterministic trim
                # fallback below still reports what WOULD change.
                ai = {"error": "dry_run"}
            else:
                report.ai_attempts += 1
                ai = revise_via_ai(r, plain, reason, cfg, session)
                # v1.2.1 — the budget tallies MODEL CALLS: a chain walk
                # (404 retirement) can issue several per row; count them
                # all so MAX_AI_PER_RUN stays a real ceiling.
                extra = (ai.get("calls") or 1) - 1
                if extra > 0:
                    report.ai_attempts += extra
            if ai.get("text"):
                # v1.2.1 — the provider that ACTUALLY answered (the chain's
                # model, or the OpenAI-compatible model), never a stale env
                # default: the audit row the site's admin panel reads must
                # be attributable.
                res = apply_revision(pg, r, ai["text"], mode="ai",
                                     provider=ai.get("provider") or ai_provider_name(cfg), report=report)
                if res.get("ok"):
                    report.fixed += 1
                    report.fixed_ai += 1
                    if len(report.samples_fixed) < 12:
                        report.samples_fixed.append({"id": rid, "title": title, "mode": "ai", "len_before": res["len_before"], "len_after": res["len_after"]})
                    continue
                report.write_errors += 1
                if len(report.samples_failed) < 12:
                    report.samples_failed.append({"id": rid, "title": title, "error": res.get("error")})
                continue
            err = ai.get("error", "ai_failed")
            report.ai_rejections[err] = report.ai_rejections.get(err, 0) + 1
            # fallback: the deterministic cut (unless the admin opted out)
            if cfg["fallback_to_trim"] and reason != "code_artifact":
                t = trim_to_complete_sentence(plain)
                if t and len(t) >= max(80, len(plain) * 0.4):
                    res = apply_revision(pg, r, t, mode="trim", report=report)
                    if res.get("ok"):
                        report.fixed += 1
                        report.fixed_trim += 1
                        if len(report.samples_fixed) < 12:
                            report.samples_fixed.append({"id": rid, "title": title, "mode": "trim(fallback)", "len_before": res["len_before"], "len_after": res["len_after"]})
                        continue
            if len(report.samples_failed) < 12:
                report.samples_failed.append({"id": rid, "title": title, "error": err})

        if len(rows) < PAGE_SIZE:
            break
    else:
        report.rows_touched_limit = True

    # v1.1.0 — persist the resume position: cap-hit → the last id seen;
    # natural end → wrapped to 0 (next run sweeps from the top again).
    report.cursor_next = cursor if report.rows_touched_limit else 0
    report.wrapped = not report.rows_touched_limit
    if report.cursor_persisted and not cfg["dry_run"]:
        st = pg.upsert_merge(
            "trim_state", {"k": "cursor", "last_id": report.cursor_next, "updated_at": int(time.time() * 1000)}, unique="k"
        )
        if st not in (200, 201, 204):
            print(
                "WARNING: could not persist the scan cursor (HTTP %s) — the next run restarts at id %d."
                % (st, report.cursor_start),
                file=sys.stderr,
            )

    # ── the report ────────────────────────────────────────────────────────
    lines = report.summary_lines()
    print("\n".join(lines))
    if report.samples_fixed:
        print("\nfixed samples:")
        for s in report.samples_fixed[:8]:
            print("  #%s %s — %s → %s chars (%s)" % (s["id"], s["title"][:48], s.get("len_before"), s.get("len_after"), s.get("mode")))
    if report.samples_failed:
        print("\nunfixed samples (see reasons above):")
        for s in report.samples_failed[:8]:
            print("  #%s %s — %s" % (s["id"], s["title"][:48], s.get("error")))

    # GitHub Actions step summary (a markdown table) when available
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        try:
            with open(summary_path, "a", encoding="utf-8") as f:
                f.write("\n## gjg-job-trimmer v%s — %s%s\n\n" % (VERSION, report.mode, " (dry run)" if report.dry_run else ""))
                f.write("| metric | count |\n|---|---|\n")
                f.write("| rows scanned (live, auto-scraped) | %d |\n" % report.scanned)
                f.write("| scan position | resumed at id %d → next run at id %d%s |\n"
                        % (report.cursor_start, report.cursor_next, " (wrapped)" if report.wrapped else ""))
                f.write("| complete | %d |\n" % report.complete)
                f.write("| incomplete | %d |\n" % report.incomplete)
                f.write("| fixed | %d (trim %d / ai %d) |\n" % (report.fixed, report.fixed_trim, report.fixed_ai))
                f.write("| skipped (too destructive / needs AI) | %d / %d |\n" % (report.skipped_too_destructive, report.needs_ai))
                f.write("| write errors | %d |\n" % report.write_errors)
                if cfg["mode"] == "ai" and (cfg["ai_key"] or (cfg["cf_account"] and cfg["cf_token"])):
                    f.write("| AI lane | configured (%s) — %d attempt(s), budget %d/run |\n"
                            % (report.ai_provider or ai_provider_name(cfg), report.ai_attempts, cfg["max_ai_per_run"]))
                if report.degraded:
                    f.write("| AI lane | **NOT configured** — MODE=ai degraded to trim; set OPENAI_API_KEY, or the scraper's CF_ACCOUNT_ID + CF_API_TOKEN pair (already in repo secrets) |\n")
                if not report.cursor_persisted:
                    f.write("| scan cursor | **not persisted** — trim_state is missing; run job-trimmer/schema.sql once |\n")
                if report.ai_rejections:
                    f.write("\n**AI rejections:** " + ", ".join("`%s` × %d" % kv for kv in sorted(report.ai_rejections.items(), key=lambda kv: -kv[1])) + "\n")
                if report.by_reason:
                    f.write("\n**Reasons:** " + ", ".join("`%s` × %d" % kv for kv in sorted(report.by_reason.items(), key=lambda kv: -kv[1])) + "\n")
                if report.samples_fixed:
                    f.write("\n**Fixed samples:**\n\n")
                    for s in report.samples_fixed[:10]:
                        f.write("- `#%s` %s (%s, %s→%s chars)\n" % (s["id"], str(s["title"])[:60], s.get("mode"), s.get("len_before"), s.get("len_after")))
        except OSError:
            pass

    # machine-readable report next to the summary
    try:
        with open("run-report.json", "w", encoding="utf-8") as f:
            json.dump(
                {
                    "version": VERSION,
                    "mode": report.mode,
                    "dry_run": report.dry_run,
                    "ran_at": datetime.now(timezone.utc).isoformat(),
                    "scanned": report.scanned,
                    "complete": report.complete,
                    "incomplete": report.incomplete,
                    "by_reason": report.by_reason,
                    "fixed": report.fixed,
                    "fixed_trim": report.fixed_trim,
                    "fixed_ai": report.fixed_ai,
                    "skipped_too_destructive": report.skipped_too_destructive,
                    "needs_ai": report.needs_ai,
                    "write_errors": report.write_errors,
                    "ai_rejections": report.ai_rejections,
                    "ai_configured": report.ai_configured,
                    "ai_provider": report.ai_provider,
                    "ai_attempts": report.ai_attempts,
                    "degraded": report.degraded,
                    "cursor_start": report.cursor_start,
                    "cursor_next": report.cursor_next,
                    "wrapped": report.wrapped,
                    "cursor_persisted": report.cursor_persisted,
                    "samples_fixed": report.samples_fixed,
                    "samples_failed": report.samples_failed,
                    "rows_touched_limit": report.rows_touched_limit,
                },
                f,
                indent=2,
            )
    except OSError:
        pass

    # exit 0 when the run itself completed (skips are outcomes, not failures)
    return 0 if report.write_errors < max(10, report.fixed) else 1


if __name__ == "__main__":
    sys.exit(main())
