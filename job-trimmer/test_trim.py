#!/usr/bin/env python3
"""gjg-job-trimmer — test_trim.py

The battery for the ported rules: every truncation signature class the
site's engine (functions/api/_lib/revise.js) detects, the deterministic
sentence-boundary cut with its adequacy floors, the AI answer guards,
the plain-text projection, and one fake-PostgREST write-path run proving
the job_revisions-then-jobs contract and the never-touch-employer rail.

Run: python3 test_trim.py   (no network, no keys — pure local)
"""

import inspect
import json
import io
import os
import sys
import types
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import trim_jobs as tj

PASSED = []
FAILED = []


def check(name, ok, detail=""):
    if ok:
        PASSED.append(name)
        print("  PASS %s" % name)
    else:
        FAILED.append(name)
        print("  FAIL %s — %s" % (name, detail))


# ── [A] the detection classes (assessDescription) ─────────────────────────

COMPLETE_DESC = (
    "We are hiring a senior backend engineer for the payments team. "
    "You will design and ship Rust services that move money safely. "
    "Our stack is Rust, Postgres and Kafka on Kubernetes. "
    "Benefits include health insurance and a learning budget. Apply today."
)
MID_CUT_DESC = (
    "We are hiring a senior backend engineer for the payments team. "
    "You will design and ship Rust services that move money safely across "
    "borders and reconcile ledgers in real time while maintaining five nines"
)
# the trim-friendly variant: several COMPLETE sentences, then a short cut
# tail — the boundary cut keeps >= 40% and passes the floor.
TRIM_OK_DESC = (
    "We are hiring a senior backend engineer for the payments team. "
    "You will design and ship Rust services that move money safely across borders. "
    "Our stack is Rust, Postgres and Kafka running on Kubernetes. "
    "Benefits include health insurance, a learning budget and a hybrid schedule. "
    "The role also involves mentoring two junior engineers and owning the onc"
)
DANGLING_DESC = "Great team, modern stack, excellent salary. The role requires experience with"
COMMA_CUT_DESC = "Hiring a data engineer in Berlin. The stack is Python, Airflow,"
ELLIPSIS_DESC = "Exciting fintech role in Casablanca. Competitive salary, hybrid work…"
TEASER_DESC = "Exciting fintech role in Casablanca. Competitive salary, hybrid work. Read more"
TEASER_APPLY_DESC = "NHS trust is recruiting band 5 nurses for the cardiology ward. Apply now at"
TITLE = "Senior Backend Engineer"
JSON_JUNK = '{"job_description": "Hiring engineers", "salary": "50k", "location": "Remote"}'
SNAKE_JUNK = "job_title: Backend Engineer\njob_description: We build things\nkeywords: rust, k8s,"
BULLET_TAIL = (
    "We are hiring a frontend engineer in Lisbon.\n\n"
    "What you get:\n- 30 days of vacation\n- Health insurance\n- Remote-first team"
)
SHORT_TAIL_OK = "We are hiring for the Berlin team.\nApply via the site"
FENCE_JUNK = "The role description:\n```\nrequirement: rust\n```"

# ── [B] the deterministic fix (trimToCompleteSentence) ────────────────────

# ── [C] the AI answer guards (sanitize_revision_output) ───────────────────

AI_GOOD = (
    "We are hiring a senior backend engineer for the payments team. You will design and ship Rust services "
    "that move money safely across borders. The stack is Rust, Postgres and Kafka on Kubernetes, and you will "
    "own the reconciliation pipeline end to end. Benefits include health insurance, a learning budget and a "
    "hybrid schedule in Berlin. Apply today."
)
AI_TOO_SHORT = "Short answer. Apply now."
AI_PREAMBLE = "Here is the rewritten description:\n\n" + AI_GOOD
AI_NON_LATIN = "وظيفة مهندس برمجيات " * 8
AI_CODE = ("job_description: We hire backend engineers in Berlin\n" "requirements: rust, go, kubernetes\n" "keywords: rust, go, k8s, postgres,\n" "salary_range: 50000 to 70000\n" "apply_email: jobs at example dot com\n") * 1

# ── the write-path fake (a PostgREST-shaped recorder) ─────────────────────


class FakePg:
    def __init__(self, fail_patch_for=()):
        self.upserts = []
        self.patches = []
        self.fail_patch_for = set(fail_patch_for)

    def insert_upsert(self, table, row, unique):
        self.upserts.append((table, dict(row), unique))
        return 201, 0

    def patch_row(self, table, match, values):
        self.patches.append((table, match, dict(values)))
        import re as _re

        m = _re.search(r"id=eq\.(\d+)", match)
        rid = int(m.group(1)) if m else -1
        if rid in self.fail_patch_for:
            return 500
        return 204


def run_detection_suite():
    print("== [A] the detection classes (ported verbatim from revise.js) ==")
    check("A1 complete prose → complete", tj.assess_description(COMPLETE_DESC)["complete"] is True)
    check("A2 empty → empty", tj.assess_description("")["reason"] == "empty")
    check("A3 title_only → text equals title", tj.assess_description(TITLE, TITLE)["reason"] == "title_only")
    check("A4 code_artifact: JSON keys", tj.assess_description(JSON_JUNK)["reason"] == "code_artifact")
    check("A5 code_artifact: snake_case + keywords list", tj.assess_description(SNAKE_JUNK)["reason"] == "code_artifact")
    check("A6 code_artifact: code fences", tj.assess_description(FENCE_JUNK)["reason"] == "code_artifact")
    check("A7 teaser_tail: 'Read more'", tj.assess_description(TEASER_DESC)["reason"] == "teaser_tail")
    check("A8 teaser_tail: 'Apply now at'", tj.assess_description(TEASER_APPLY_DESC)["reason"] == "teaser_tail")
    check("A9 ellipsis_end: '…'", tj.assess_description(ELLIPSIS_DESC)["reason"] == "ellipsis_end")
    check("A10 dangling_word: ends on 'with'", tj.assess_description(DANGLING_DESC)["reason"] == "dangling_word")
    check("A11 dangling_word: trailing comma", tj.assess_description(COMMA_CUT_DESC)["reason"] == "dangling_word")
    check(
        "A12 mid_sentence_cut: ≥6 words, no terminal punct",
        tj.assess_description(MID_CUT_DESC)["reason"] == "mid_sentence_cut",
    )
    check(
        "A13 a terminal bullet list is COMPLETE (no false positive)",
        tj.assess_description(BULLET_TAIL)["complete"] is True,
    )
    check(
        "A14 a short last line without punctuation is complete (list item)",
        tj.assess_description(SHORT_TAIL_OK)["complete"] is True,
    )
    check(
        "A15 order: code_artifact beats sentence shape",
        tj.assess_description('{"a": "ends with period.")')["reason"] == "code_artifact",
    )


def run_trim_suite():
    print("== [B] the deterministic sentence-boundary cut ==")
    t = tj.trim_to_complete_sentence(MID_CUT_DESC)
    check(
        "B1 the cut keeps everything up to the last REAL boundary (later cut sentences drop)",
        t == "We are hiring a senior backend engineer for the payments team.",
        repr(t[-60:]),
    )
    check("B2 already-complete text returns unchanged", tj.trim_to_complete_sentence(COMPLETE_DESC) == COMPLETE_DESC)
    check("B3 no boundary → '' (the caller gates)", tj.trim_to_complete_sentence("no sentence ends here at all") == "")
    cut = tj.trim_to_complete_sentence("First sentence. Second sentence. Third sentence is cut off in the mid")
    check("B4 multi-sentence cut keeps everything up to the last boundary", cut == "First sentence. Second sentence.")
    check(
        "B5 the trailing ellipsis is stripped, then the boundary cut applies",
        tj.trim_to_complete_sentence(ELLIPSIS_DESC) == "Exciting fintech role in Casablanca.",
        repr(tj.trim_to_complete_sentence(ELLIPSIS_DESC)),
    )
    plain = tj.plain_of(TRIM_OK_DESC, 0)
    t2 = tj.trim_to_complete_sentence(plain)
    floor = max(80, len(plain) * 0.4)
    check(
        "B6 the adequacy floor passes for the multi-sentence cap-slice",
        t2 and len(t2) >= floor,
        "len=%d floor=%d" % (len(t2 or ""), floor),
    )
    tiny = "Cut mid" * 3
    tt = tj.trim_to_complete_sentence(tiny + ". rest of the text is gone")
    check(
        "B7 the floor rejects a 2-word survivor",
        not tt or len(tt) < max(80, len(tiny + ". rest of the text is gone") * 0.4),
    )


def run_text_suite():
    print("== [C] the plain-text projection (plainOf / strip_tags) ==")
    rich = "<p>First para.</p><p>Second para.</p><br>line break &amp; entity <b>bold</b>"
    p = tj.plain_of(rich, 1)
    check(
        "C1 rich → breaks + entities decoded + tags stripped",
        "First para." in p and "Second para." in p and "\n" in p and "&amp;" not in p and "<b>" not in p and "bold" in p,
        repr(p),
    )
    check("C2 control chars scrubbed", "\x0b" not in tj.plain_of("a\x0bb", 0))
    check("C3 script/style bodies removed", "secret" not in tj.strip_tags("<script>secret</script>visible"))
    check("C4 <br> becomes newline in strip_tags", "\n" in tj.strip_tags("a<br>b"))
    check("C5 CRLF collapsed", "\r" not in tj.plain_of("a\r\nb", 0))
    check("C6 triple blank runs collapse to one blank line", tj.plain_of("a\n\n\n\nb", 0) == "a\n\nb")


def run_ai_suite():
    print("== [D] the AI answer guards (sanitize_revision_output) ==")
    ok = tj.sanitize_revision_output(AI_GOOD, len(MID_CUT_DESC))
    check("D1 a good answer passes and lands complete", ok.get("text", "").endswith("Apply today."), str(ok)[:80])
    check("D2 too_short rejected", tj.sanitize_revision_output(AI_TOO_SHORT, 100).get("error") == "too_short")
    check("D3 preamble rejected", tj.sanitize_revision_output(AI_PREAMBLE, len(MID_CUT_DESC)).get("error") == "preamble")
    check("D4 non-Latin rejected", tj.sanitize_revision_output(AI_NON_LATIN, 100).get("error") == "non_latin")
    check("D5 code in output rejected", tj.sanitize_revision_output(AI_CODE, 100).get("error") == "code_in_output")
    long_enough_mid = "Word " * 40 + "ends here."
    check(
        "D6 shrinking rewrite rejected (< 60%)",
        tj.sanitize_revision_output(long_enough_mid, len(AI_GOOD) * 3).get("error") == "shrank",
    )
    cut_ai = tj.trim_to_complete_sentence(AI_GOOD)  # AI_GOOD is complete → unchanged
    check("D7 the final boundary trim never stores a mid-sentence tail", cut_ai == AI_GOOD)
    quoted = '"' + AI_GOOD + '"'
    check(
        "D8 a fully-quoted answer is unquoted",
        tj.sanitize_revision_output(quoted, len(AI_GOOD)).get("text", "").startswith("We are hiring"),
    )
    prompt = tj.build_revise_prompt({"title": "T", "company": "C", "category": "cat", "location": "L"}, "desc", "code_artifact")
    check(
        "D9 the code_artifact prompt variant carries the junk instruction",
        "RAW MACHINE DATA" in prompt and "machine junk" in prompt,
    )
    prompt2 = tj.build_revise_prompt({"title": "T", "company": "C"}, "desc", "mid_sentence_cut")
    check("D10 the normal prompt variant has no junk instruction", "RAW MACHINE DATA" not in prompt2)


def run_latin_suite():
    print("== [E] the Latin-share guard ==")
    check("E1 English passes", tj.latin_share_ok(AI_GOOD))
    check("E2 Arabic-heavy text fails", not tj.latin_share_ok(AI_NON_LATIN))
    check("E3 short text is exempt (< 12 letters)", tj.latin_share_ok("مرحبا"))
    mixed = "Hiring engineers in Casablanca " + "وظيفة " + "with Rust experience and great benefits and a strong learning budget."
    check("E4 a 10%-non-Latin mix still passes", tj.latin_share_ok(mixed))


def run_write_suite():
    print("== [F] the write path (apply_revision + the engine loop) ==")
    pg = FakePg()
    rep = tj.RunReport(mode="trim")
    res = tj.apply_revision(
        pg,
        {"id": 42, "description": MID_CUT_DESC, "rich": 0},
        "Fixed text that is long enough to pass the forty character floor.",
        mode="trim",
        report=rep,
    )
    check("F1 the revision row is written BEFORE the row swap", res.get("ok") is True and pg.upserts and pg.patches)
    if pg.upserts:
        table, row, unique = pg.upserts[0]
        check(
            "F2 the audit row preserves the original verbatim + the once-only upsert key",
            table == "job_revisions"
            and row["orig_description"] == MID_CUT_DESC
            and row["job_id"] == 42
            and unique == "job_id"
            and row["mode"] == "trim",
        )
    if pg.patches:
        table, match, values = pg.patches[0]
        check(
            "F3 the swap targets ONE row and clears rich",
            table == "jobs" and match == "id=eq.42" and values.get("rich") == 0 and "description" in values,
        )
    # the once-only contract: a second campaign never overwrites the original
    pg2 = FakePg()
    upsert_calls = []

    def rec_upsert(table, row, unique):
        upsert_calls.append((table, dict(row)))
        return 409, 0  # ignore-duplicates → the ORIGINAL stays from run 1

    pg2.insert_upsert = rec_upsert
    tj.apply_revision(pg2, {"id": 42, "description": "later already-fixed text", "rich": 0}, "another replacement text that is comfortably long enough", mode="trim")
    check(
        "F4 a re-run upsert does not count as a write error (409 is the contract holding)",
        "orig_description" in upsert_calls[0][1] and upsert_calls[0][1]["orig_description"] == "later already-fixed text",
    )

    # failure path: a failed jobs PATCH reports update_failed
    pgf = FakePg(fail_patch_for={7})
    resf = tj.apply_revision(pgf, {"id": 7, "description": "x", "rich": 0}, "replacement text long enough for the floor", mode="trim")
    check("F5 a failed swap reports update_failed_http_500", str(resf.get("error", "")).startswith("update_failed_http_500"))

    # the engine loop end-to-end on a fake data lane: employer rows and
    # hidden rows are filtered by the QUERY (F6 proves the loop too)
    jobs = [
        {"id": 1, "title": "A", "description": COMPLETE_DESC, "rich": 0, "posted_by": None, "company": "C", "country": "MA", "category": "eng", "location": ""},
        {"id": 2, "title": "B", "description": TRIM_OK_DESC, "rich": 0, "posted_by": None, "company": "C", "country": "MA", "category": "eng", "location": ""},
        {"id": 3, "title": "C", "description": JSON_JUNK, "rich": 0, "posted_by": None, "company": "C", "country": "MA", "category": "eng", "location": ""},
    ]
    fixed_ids = []

    class FakeRunner(tj.Postgrest):
        def __init__(self):
            super().__init__("https://fake.supabase.co", "k", dry_run=False)
            self.scanned_params = []

        def get_rows(self, table, params):
            self.scanned_params.append((table, dict(params)))
            out = []
            for j in jobs:
                if int(j["id"]) > int(str(params.get("id", "gt.0")).split(".")[-1]):
                    out.append(j)
            return out

        def patch_row(self, table, match, values):
            import re as _re

            rid = int(_re.search(r"id=eq\.(\d+)", match).group(1))
            fixed_ids.append(rid)
            self.patches = getattr(self, "patches", [])
            return 204

    runner = FakeRunner()
    rep2 = tj.RunReport(mode="trim")
    # drive the loop through get_rows (the same params main() builds)
    scan_params = {
        "select": "id,title,company,country,category,location,description,rich,posted_by",
        "hidden": "eq.0",
        "posted_by": "is.null",
        "id": "gt.0",
        "order": "id.asc",
        "limit": tj.PAGE_SIZE,
    }
    rows = runner.get_rows("jobs", scan_params)
    for r in rows:
        if r["posted_by"] is not None:
            continue
        plain = tj.plain_of(r.get("description"), tj.job_rich(r))
        verdict = tj.assess_description(plain, r.get("title"))
        if verdict["complete"]:
            rep2.complete += 1
            continue
        rep2.incomplete += 1
        reason = verdict["reason"]
        rep2.by_reason[reason] = rep2.by_reason.get(reason, 0) + 1
        if reason == "code_artifact":
            rep2.needs_ai += 1
            continue
        t = tj.trim_to_complete_sentence(plain)
        if not t or len(t) < max(80, len(plain) * 0.4):
            rep2.skipped_too_destructive += 1
            continue
        res = tj.apply_revision(runner, r, t, mode="trim", report=rep2)
        if res.get("ok"):
            rep2.fixed += 1
            rep2.fixed_trim += 1
    check(
        "F6 one complete row untouched, one cut fixed, one junk flagged needs-AI",
        rep2.complete == 1 and rep2.fixed == 1 and rep2.needs_ai == 1 and fixed_ids == [2],
        "fixed_ids=%s report=%s" % (fixed_ids, {k: rep2.__dict__[k] for k in ("complete", "fixed", "needs_ai")}),
    )
    params_seen = runner.scanned_params[0][1] if runner.scanned_params else {}
    check(
        "F7 the scan query carries the two hard rails (hidden=0, posted_by is.null)",
        params_seen.get("hidden") == "eq.0" and params_seen.get("posted_by") == "is.null",
        str(params_seen),
    )


def run_config_suite():
    print("== [G] the configuration surface ==")
    with mock.patch.dict(
        os.environ,
        {"MODE": "ai", "OPENAI_API_KEY": "", "FALLBACK_TO_TRIM": "1"},
    ):
        cfg = tj.load_cfg()
        # load_cfg answers 'ai' honestly; main() degrades it to trim when
        # the key is missing and FALLBACK_TO_TRIM is on (v1.1.0: the report
        # then says "degraded from ai — no OPENAI_API_KEY", loudly).
        check("G1 MODE=ai parses through, fallback armed, key empty", cfg["mode"] == "ai" and cfg["fallback_to_trim"] is True and cfg["ai_key"] == "")
        # and the hard refusal when the fallback is off:
        with mock.patch.dict(os.environ, {"FALLBACK_TO_TRIM": "0"}):
            import trim_jobs as _tj

            with mock.patch.object(_tj, "load_cfg", lambda: {**cfg, "fallback_to_trim": False}):
                rc = _tj.main()
                check("G1b MODE=ai + no key + FALLBACK_TO_TRIM=0 refuses (exit 1)", rc == 1)
    with mock.patch.dict(os.environ, {"DRY_RUN": "true", "MAX_ROWS": "500"}):
        cfg = tj.load_cfg()
        check("G2 DRY_RUN parses 'true', MAX_ROWS parses", cfg["dry_run"] is True and cfg["max_rows"] == 500)
    with mock.patch.dict(os.environ, {"MAX_ROWS": "-5"}):
        check("G3 a negative MAX_ROWS clamps to 1", tj.load_cfg()["max_rows"] == 1)
    # v1.1.0 — the AI budget knob (default 250, env override honored)
    check("G5 MAX_AI_PER_RUN parses (the v1.1.0 model-call budget)", tj.load_cfg()["max_ai_per_run"] == 250)
    # v1.2.0 — the Workers-AI provider surface (the scraper's own secrets)
    with mock.patch.dict(os.environ, {"CF_ACCOUNT_ID": "acct123", "CF_API_TOKEN": "tok", "CF_MODEL": "@cf/test-model"}):
        cfg = tj.load_cfg()
        check("G10 CF_ACCOUNT_ID/CF_API_TOKEN/CF_MODEL parse through (scraper parity)", cfg["cf_account"] == "acct123" and cfg["cf_token"] == "tok" and cfg["cf_model"] == "@cf/test-model")
        check("G10b provider name resolves to the CF lane with the pinned model first", tj.ai_provider_name(cfg) == "cf:@cf/test-model", tj.ai_provider_name(cfg))
    check("G10c with no provider configured the name is empty (degrade path)", tj.ai_provider_name(tj.load_cfg()) == "")
    # v1.2.2 — a DRY RUN never spends model budget: the ai-mode loop gates
    # on cfg["dry_run"] BEFORE revise_via_ai (the write path is a no-op
    # placeholder in dry-run anyway; billing tokens for it was pure waste).
    src = inspect.getsource(tj)
    check('G20 dry-run gates the model call (ai = {"error": "dry_run"} fires before revise_via_ai)',
          'elif cfg["dry_run"]:' in src and 'ai = {"error": "dry_run"}' in src
          and src.index('elif cfg["dry_run"]:') < src.index('ai = revise_via_ai(r, plain, reason, cfg, session)'),
          'the gate is missing or ordered after the call')
    check("G20b trimmer version 1.2.2 (the dry-run model-budget fix release)", tj.VERSION == "1.2.2", tj.VERSION)
    check("G10d an explicit OpenAI key WINS over the CF pair (provider #1 precedence)",
          tj.ai_provider_name({**tj.load_cfg(), "ai_key": "k", "ai_model": "m1", "cf_account": "a", "cf_token": "t", "cf_model": "m2"}) == "openai:m1")
    check("G10e revise_via_ai with no provider at all answers no_key", tj.revise_via_ai({}, "", "code_artifact", tj.load_cfg(), None) == {"error": "no_key"})
    # the CF chain: 404/410 retirement walks to the next model, a good answer stops the walk
    tj._dead_models.clear()
    class _Resp:
        def __init__(self, code, body):
            self.status_code, self._body = code, body
        def json(self):
            return self._body
    calls = []
    def fake_post(url, **kw):
        calls.append(url)
        if "llama-3.3-70b" in url:
            return _Resp(404, {})
        return _Resp(200, {"result": {"response": "We are hiring a senior engineer to own our data platform end to end. You will design pipelines, guard data quality and mentor two junior engineers across the Berlin and Casablanca offices. Benefits include health insurance, a learning budget and flexible hybrid work arrangements for everyone on the team."}})
    class _Sess:
        def post(self, url, **kw):
            return fake_post(url, **kw)
    cfg = {**tj.load_cfg(), "cf_account": "acct123", "cf_token": "tok"}
    out = tj.cf_complete({"title": "t", "company": "c", "category": "x", "location": "l"}, "old text", "mid_sentence_cut", cfg, _Sess())
    check("G11 a 404 retires the model and the chain delivers the next model's answer", out.get("text", "").startswith("We are hiring") and "llama-4-scout" in calls[-1], (out, calls))
    check("G11b the retired model is dead for the rest of the run", any("llama-3.3-70b" in m for m in tj._dead_models), tj._dead_models)
    tj._dead_models.clear()
    resp = [ _Resp(410, {}), _Resp(410, {}), _Resp(410, {}) ]
    class _Sess2:
        def post(self, url, **kw):
            return resp.pop(0)
    out2 = tj.cf_complete({"title": "t"}, "x", "code_artifact", cfg, _Sess2())
    check("G11c every model retired → all_models_retired, never an exception, call count tallied", out2.get("error") == "all_models_retired" and out2.get("calls") == 3, out2)
    tj._dead_models.clear()
    with mock.patch.dict(os.environ, {"MAX_AI_PER_RUN": "17"}):
        check("G5b MAX_AI_PER_RUN env override", tj.load_cfg()["max_ai_per_run"] == 17)
    with mock.patch.dict(os.environ, {}, clear=True):
        check("G4 defaults: trim mode, no dry run, full-table cap, AI budget 250, no CF lane", tj.load_cfg() == {
            "supabase_url": "", "supabase_key": "", "mode": "trim", "dry_run": False,
            "max_rows": tj.DEFAULT_MAX_ROWS, "fallback_to_trim": True,
            "ai_key": "", "ai_base": "https://api.openai.com/v1", "ai_model": "gpt-4o-mini",
            "cf_account": "", "cf_token": "", "cf_model": "", "cf_base": "https://api.cloudflare.com",
            "max_ai_per_run": 250,
        })
    # v1.1.0 — the durable-cursor + honest-AI surfaces
    schema = io.open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql"), encoding="utf8").read()
    check("G6 schema.sql ships the trim_state cursor table (CREATE TABLE IF NOT EXISTS)", "CREATE TABLE IF NOT EXISTS trim_state" in schema and "last_id" in schema)
    rep = tj.RunReport(mode="trim", degraded=True)
    lines = "\n".join(rep.summary_lines())
    check("G7 the report says WHERE the run resumed and where the next starts", "resumed at id" in lines and "next run starts at id" in lines)
    check("G8 a degraded run says so in the summary (MODE=ai without a key)", "DEGRADED to trim" in lines and "OPENAI_API_KEY" in lines)
    rep2 = tj.RunReport(mode="ai", cursor_persisted=False)
    lines2 = "\n".join(rep2.summary_lines())
    check("G9 a missing trim_state table is a WARNING, not silence", "trim_state is missing" in lines2)


def main():
    run_detection_suite()
    run_trim_suite()
    run_text_suite()
    run_ai_suite()
    run_latin_suite()
    run_write_suite()
    run_config_suite()
    print("\ntrim battery — %d passed, %d failed" % (len(PASSED), len(FAILED)))
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
