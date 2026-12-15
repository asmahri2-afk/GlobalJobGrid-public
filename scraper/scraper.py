# ©️ Asmahri Abderrahman 2026. All rights reserved.
"""Structured job feeds scraper (v6.64.15).

Runs on GitHub Actions (public-repo unlimited minutes). CONFIG-DRIVEN
since v6.34.0: the source list AND the AI key pool come from the site —

    GET {SITE_URL}/api/ingest?config=1    (Bearer INGEST_SECRET)

—which serves exactly what the dashboard saves: the Data Sources panel's
feed list (the state_rows 'feeds' row) and the AI Center's key pool
(ai_keys table rows, up to 4 slots per provider). One paste in the
dashboard lights up both the edge pipeline and this scraper. If the
config channel is down, scraper/sources.json (the same list, mirrored)
is the fallback.

The scraper mirrors the site's own AI discipline (functions/api/_lib/
ai.js) for messy sources and thin descriptions: the same provider pool
(Gemini / Groq / Mistral / Z.AI / Puter / OpenRouter / Cerebras /
NVIDIA), the same per-provider model ladders, key-slot rotation on
429/503/529 (honoring Retry-After) and dead-key rotation on 401/402/403,
provider cooldowns after consecutive failures — then a run-end
pool_report POST ships the per-provider/per-slot verdicts back into
ai_pool_state (the admin AI-status panel renders them). The optional
Workers-AI REST polish (CF_API_TOKEN) stays as the final fallback lane.

Feed types (the dashboard's vocabulary — config.js DEFAULT_FEEDS and
the Data Sources panel):
    json-api    generic jobicy-style JSON (jobs[] or a bare array)
    remotive    remotive.com JSON (labeled Location/Type/Salary bits)
    rss / gnews generic RSS 2.0 / Atom with the edge's geo-hint
                (channel title "…jobs in X") + URL-slug company logic
    greenhouse  ATS board by id (boards-api.greenhouse.io)
    lever       ATS board by company (api.lever.co)            [v6.34.0]
    websearch   Z.AI web-search discovery (zai pool keys)      [v6.34.0]
    parallel    parallel.ai search (parallel pool keys). A query
                that starts with http(s) is FETCHED as a feed
                endpoint instead of searched (the whatjobs entry)
                                                                    [v6.34.0]
Plus the legacy dedicated mappers (remoteok / himalayas / wwr / jobicy)
for older sources.json entries.

Scrape order is RANDOM each run (the owner's design: consecutive runs
must not hammer the sources in the same sequence). SCRAPER_SEED pins
the shuffle for reproducible test runs.

Ship contract:
    POST {SITE_URL}/api/ingest  Authorization: Bearer {INGEST_SECRET}
    {"jobs": [...]}             (max 50/batch)
    POST {SITE_URL}/api/ingest  {"pool_report": {...}}  (run-end telemetry)

Exit codes (v6.37.3 — all fail-loud): 0 ok · 1 missing secret/SITE_URL ·
    2 zero jobs + failed sources · 3 ship/transport failure ·
    4 secret mismatch · 5 ingest 429 after 3 attempts (batch dropped —
    was silently green before v6.37.3)

Why outside Cloudflare: the edge pipeline spends ~50 subrequests per run
plus AI chains; here GitHub pays the compute and the edge's cost per
50-job batch is ONE request.
"""

import collections
import html
import itertools
import json
import os
import random
import re
import sys
from email.utils import parsedate_to_datetime
import time
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import requests

SITE_URL = (os.environ.get("SITE_URL") or "").rstrip("/")
# PUBLIC COPY: no default URL — SITE_URL comes from the repo variable.
if not SITE_URL:
    print("FATAL: SITE_URL is not set (repo variable or env)", file=sys.stderr)
    sys.exit(1)
INGEST_SECRET = os.environ.get("INGEST_SECRET") or ""
CF_ACCOUNT_ID = os.environ.get("CF_ACCOUNT_ID") or ""
CF_API_TOKEN = os.environ.get("CF_API_TOKEN") or ""
# Polish fallback lane (Workers AI REST). @cf/moonshotai/kimi-k2.7-code
# answered 410 Gone on 2026-11-24 — the default is the edge's own
# verified live chain head. CF_MODEL pins any other catalog model.
CF_MODEL = os.environ.get("CF_MODEL") or "@cf/meta/llama-3.3-70b-instruct-fp8-fast"
CF_POLISH_CHAIN = [
    "@cf/meta/llama-3.3-70b-instruct-fp8-fast",
    "@cf/meta/llama-4-scout-17b-16e-instruct",
    "@cf/meta/llama-3.2-3b-instruct",
]

MAX_BATCH = 50          # the API lane's hard cap (cron.js handleIngest)
HTTP_TIMEOUT = 25
ENRICH_LIMIT = int(os.environ.get("ENRICH_LIMIT") or 60)   # max AI extraction calls per run
# (60 since v6.34.2: the v6.34.1 run finished 40/40 in seconds — the pool
# has headroom, and 100 rows were being dropped with the tail lanes never
# seeing AI budget under the old FIFO queue)
AI_BUDGET_S = int(os.environ.get("AI_BUDGET_S") or 300)    # wall clock for the whole AI phase
# v6.82.1 — the pass AI budget is SPLIT between the two AI lanes. The
# first live v6.82.0 run (2026-12-15) spent the whole 300 s in the enrich
# lane (49 of 60 rows, the zai keys throttled) and the review lane then
# started past the pass deadline: pool.chat answers None without touching
# a provider, every batch came back empty and all 302 new rows were
# "unreviewed" — 0 shipped, and nothing in the log said why. The enrich
# lane now has its own wall (it keeps the rest for the next pass) and the
# review lane — the lane that decides admissibility — a floor of its own
# when it starts, so it can never be starved by the lane that polishes
# fields.
ENRICH_BUDGET_S = int(os.environ.get("ENRICH_BUDGET_S") or 120)          # the enrich lane's own wall (normal pass)
MARATHON_ENRICH_BUDGET_S = int(os.environ.get("MARATHON_ENRICH_BUDGET_S") or 600)  # per pass, in a marathon
REVIEW_MIN_BUDGET_S = int(os.environ.get("REVIEW_MIN_BUDGET_S") or 150)  # the review lane's floor when it starts
PUBLISHED_WITHIN_DAYS = 60
MAX_PER_SOURCE = 60     # the edge slices every feed at 60 items
KEY_COOLDOWN_CAP_S = 300  # Retry-After is honored but never trusted past 5 min

# ── v6.77.0 — the listing standard, scraper side ────────────────────────────
# The site (functions/api/_lib/listing_standard.js) admits a NEW listing only
# when the page built from it carries real content. The scraper applies the
# same rules BEFORE shipping, so a row is reviewed and carried only when the
# edge will accept it. The word floors mirror the edge's constants; the caps
# match LISTING_DESC_CAP.
STANDARD_MIN_WORDS = 120          # a reviewed row (AI verdict ok)
STANDARD_MIN_WORDS_UNREVIEWED = 200  # no verdict — the floor for an
                                     # employer-controlled link
STANDARD_DESC_CAP = 6000
DESCRIPTION_MIN_CHARS = 600       # the OLD stored cut — kept as the marker
                                     # below which a description is "thin"
# The redirect hops the edge refuses as apply links (listing_standard.js
# REDIRECT_HOP_HOSTS + the google.com/url redirector). A row whose link goes
# through one of these names no publisher and ships nothing.
REDIRECT_HOP_HOSTS = {
    "news.google.com", "t.co", "bit.ly", "tinyurl.com", "goo.gl",
    "shorturl.at", "lnkd.in", "ow.ly", "buff.ly", "is.gd", "cutt.ly",
}
# The ATS boards the edge counts as employer-controlled (an employer writes
# and owns the posting; the host merely serves it).
ATS_HOSTS = {
    "greenhouse.io", "lever.co", "ashbyhq.com", "workable.com",
    "smartrecruiters.com", "bamboohr.com", "breezy.hr", "jobvite.com",
    "myworkday.com", "workday.com", "icims.com", "jazzhr.com",
    "recruitee.com", "teamtailor.com", "personio.de",
}
# The aggregators the edge's SITE_BLOCKLIST refuses as employer sites — a
# link to one of these is NOT an employer-controlled page (the board re-
# publishes other people's postings; the employer does not control it).
# Mirrors the [sameas-parity] list the edge and the SPA keep identical.
AGGREGATOR_HOSTS = {
    "remotive.com", "weworkremotely.com", "weworkremotely.co", "himalayas.app",
    "jobicy.com", "realworkfromanywhere.com", "politepaul.com", "linkedin.com",
    "indeed.com", "glassdoor.com", "ziprecruiter.com", "glassdoor.co.uk",
    "jooble.org", "join.com", "welcometothejungle.com", "jobteaser.com",
    "stepstone.com", "xing.com", "monster.com", "monster.co.uk",
    "totaljobs.com", "reed.co.uk", "cv-library.co.uk", "jobserve.com",
    "dice.com", "builtin.com", "angellist.com", "wellfound.com",
    "ycombinator.com", "hired.com", "vettery.com", "otta.com", "cord.co",
    "medium.com", "substack.com", "github.io", "notion.site", "typeform.com",
    "forms.gle", "docs.google.com", "apply.now", "forms.office.com",
    "yubhub.co", "authenticjobs.com", "whatjobs.com", "reliefweb.int",
    "remotefirstjobs.com", "jawb.ma", "lexgo.be", "jobsquare.ma",
    "remoteok.com", "workingnomads.com", "devglobaljobs.com",
}
REVIEW_LIMIT = int(os.environ.get("REVIEW_LIMIT") or 45)   # max AI review CALLS per run
REVIEW_BATCH = 15          # candidates per review call (id, url host, text)
# The provider ids the edge's normalizeReview accepts in `by` (a verdict
# stamped with anything else is no review at all there). Must equal the
# edge's REVIEW_PROVIDERS — pinned by the pool battery against the source.
# v6.81.0: sambanova out (card + prepaid credits — the v6.10 money rule),
# bigmodel/gonka/modelscope/inpherio/bazaarlink in — same ids as the
# edge's v6.81.0 REVIEW_PROVIDERS.
REVIEW_PROVIDERS = frozenset(
    ["gemini", "groq", "cohere", "zai", "puter", "openrouter", "bigmodel", "gonka", "modelscope", "inpherio", "bazaarlink", "vikasit", "nvidia"])
# ── v6.82.0 — THE MARATHON (backfill) KNOBS ────────────────────────────────
# A normal run is one pass at the small budgets above (≤60 enrich + ≤45
# review calls, a 5-minute AI wall). A backfill run requested from the AI
# Center (or SCRAPER_MODE=backfill on a manual dispatch) lifts the per-pass
# caps and loops pass after pass until a pass finds nothing new, every
# configured provider is spent, or the run wall arrives. GitHub kills a job
# at 6h; the workflow's timeout is 345 min and the scraper stops itself at
# MARATHON_MAX_S so the sync lanes and the final report still fit.
MARATHON_MAX_S = int(os.environ.get("MARATHON_MAX_S") or 5 * 3600)
MARATHON_MAX_PASSES = int(os.environ.get("MARATHON_MAX_PASSES") or 60)
MARATHON_PASS_GAP_S = int(os.environ.get("MARATHON_PASS_GAP_S") or 45)
MARATHON_PASS_AI_S = int(os.environ.get("MARATHON_PASS_AI_S") or 1500)   # AI wall per pass
MARATHON_ENRICH_LIMIT = int(os.environ.get("MARATHON_ENRICH_LIMIT") or 100000)
MARATHON_REVIEW_LIMIT = int(os.environ.get("MARATHON_REVIEW_LIMIT") or 100000)
MARATHON_PAGE_FETCH_LIMIT = int(os.environ.get("MARATHON_PAGE_FETCH_LIMIT") or 150)
MARATHON_PAGE_FETCH_BUDGET_S = 180   # page-fetch wall per pass
DISCOVERY_EVERY_N_PASSES = 10        # search-discovery feeds run on pass 1, then every Nth pass
# "All AI resources run out" needs a definition. A provider is SPENT for
# the run after it has been parked EXHAUST_AFTER_PARKS times over the run (each
# park = 2 failed walks + a 90s cooldown): a daily quota or every key is
# gone. A url that failed transiently STUCK_AFTER_STREAK passes in a row
# (a page that never answers) is skipped for the rest of the run.
EXHAUST_AFTER_PARKS = 3
STUCK_AFTER_STREAK = 3
# Monthly-quota providers keep a per-run share so a marathon on day one
# cannot empty the quota the site's other AI features need all month:
# Cohere (1,000 calls/month) and Gonka (1M tokens/month).
RUN_CALL_CAPS = {"cohere": 250, "gonka": 120}
DRY_RUN = bool(os.environ.get("SCRAPER_DRY_RUN"))   # fetch + review, no ship
# English test (the edge's looksEnglish): the share of tokens drawn from
# the commonest English function words must reach this floor. Calibrated on
# real postings — Spanish/Portuguese cognate text measures below, true
# English clears it comfortably.
ENGLISH_STOPWORDS = {
    "the", "and", "to", "of", "a", "in", "for", "with", "is", "on", "our",
    "you", "will", "be", "as", "or", "an", "we", "are", "this", "that",
    "from", "at", "by", "it", "their", "your", "all", "not", "have", "has",
    "can", "who", "they", "if", "into", "any", "each", "other", "more",
    "most", "about", "do", "does", "was", "were", "been", "his", "her",
    "its", "one", "also", "how", "out", "up", "down", "over", "under",
    "between", "during", "before", "after", "within", "without", "while",
    "then", "than", "there", "here", "where", "when", "what", "which",
    "whose", "why", "again", "still", "just", "only", "very", "much",
    "many", "both", "such", "own", "same", "so", "no", "yes",
}
ENGLISH_MIN_SHARE = 0.10

CATEGORIES = [
    "Software Development", "Design", "Marketing", "Sales",
    "Customer Support", "Product", "Data", "DevOps", "Writing",
    "Finance", "Other",
]

CATEGORY_KEYWORDS = {
    "Software Development": ["software", "developer", "engineer", "programmer", "full stack", "fullstack", "frontend", "backend", "web developer", "mobile", "ios", "android", "devtools"],
    "Design": ["designer", "design", "ux", "ui", "graphic", "illustrator", "brand"],
    "Marketing": ["marketing", "seo", "growth", "content strategist", "social media", "brand manager", "copywriter"],
    "Sales": ["sales", "account executive", "account manager", "business development", "bdm", "sdr", "bdr", "revenue"],
    "Customer Support": ["support", "customer service", "success manager", "help desk", "community manager"],
    "Product": ["product manager", "product owner", "product "],
    "Data": ["data", "analyst", "analytics", "scientist", "machine learning", "ml engineer", "bi "],
    "DevOps": ["devops", "sre", "site reliability", "infrastructure", "platform engineer", "cloud engineer", "sysadmin"],
    "Writing": ["writer", "technical writer", "content writer", "editor", "documentation"],
    "Finance": ["finance", "accountant", "accounting", "bookkeep", "financial analyst", "payroll"],
}

HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; job-feed-bot/6.34)"}
SESSION = requests.Session()
SESSION.headers.update(HEADERS)

# ── v6.64.15 (external-audit finding 4): the DNS-rebinding wall ──────────
# safe_url() validates every outbound target (scheme, port, credentials,
# private/reserved DNS answers) and _fetch_validated re-validates each
# redirect hop — but requests resolves the hostname a SECOND time when the
# socket actually opens. A DNS-rebinding domain can answer a public IP to
# the validation lookup and a private IP to the connect lookup. This
# adapter closes that gap: one resolution AT CONNECT TIME, re-validated,
# and the connection is PINNED to that IP while SNI, the Host header and
# certificate verification stay on the ORIGINAL hostname — the pin never
# weakens TLS. IP-literal URLs (already validated by safe_url) take the
# default path; an unresolvable host raises like a normal DNS failure.
def _resolve_pinned_ip(host: str) -> str:
    """One validated public IP for the connection. Any private/reserved
    answer, or no answer at all, raises — the rebinding refusal."""
    import ipaddress
    import socket
    infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
    pinned = None
    for info in infos or []:
        ip = ipaddress.ip_address(info[4][0])
        if not ip.is_global:
            raise ValueError(f"rebind wall: {host} answers {ip} (private/reserved)")
        if pinned is None:
            pinned = str(ip)
    if pinned is None:
        raise ValueError(f"rebind wall: {host} does not resolve")
    return pinned


# The resolver sits behind a module name so the offline battery can pin it
# (the DNS_RESOLVER doctrine).
PIN_RESOLVER = _resolve_pinned_ip


def make_pinned_pool(scheme, ip, port, host, timeout):
    """The pinned connection pool (module-level so the offline battery can
    replace it with a recorder). TLS pins: server_hostname (SNI + the
    certificate check) and assert_hostname both stay on the ORIGINAL
    hostname while the socket speaks to the validated IP."""
    import urllib3

    def _t(v):
        if isinstance(v, (tuple, list)) and len(v) == 2:
            return urllib3.Timeout(connect=v[0], read=v[1])
        return v

    if scheme == "https":
        return urllib3.HTTPSConnectionPool(
            host=ip, port=port, server_hostname=host, assert_hostname=host,
            timeout=_t(timeout), maxsize=2, block=False, retries=False)
    return urllib3.HTTPConnectionPool(host=ip, port=port, timeout=_t(timeout),
                                      maxsize=2, block=False, retries=False)


class _PinnedDNSAdapter(requests.adapters.HTTPAdapter):
    """Mounted on SESSION for http/https: every domain-name request is
    resolved and validated at connect time, then pinned to that IP. The
    urlopen call mirrors what requests' own adapter issues (redirect=False
    + assert_same_host=False + preload_content=False + decode_content=
    False — redirect hops are re-validated by hand in _fetch_validated)."""

    def send(self, request, *args, **kwargs):
        from urllib.parse import urlsplit
        import ipaddress
        u = urlsplit(request.url)
        host = (u.hostname or "").lower().rstrip(".")
        literal = False
        if host:
            try:
                ipaddress.ip_address(host)
                literal = True
            except ValueError:
                literal = False
        if not host or literal:
            return super().send(request, *args, **kwargs)
        ip = PIN_RESOLVER(host)
        port = u.port or (443 if u.scheme == "https" else 80)
        # urllib3 derives the wire Host header from the POOL host (the IP
        # here) — pin it to the original hostname explicitly so vhosts,
        # CDNs and signed-feed routers keep seeing the real name.
        default_port = 443 if u.scheme == "https" else 80
        request.headers.setdefault("Host", host if port == default_port else f"{host}:{port}")
        pool = make_pinned_pool(u.scheme, ip, port, host, kwargs.get("timeout"))
        # v6.82.2 — translate urllib3's errors the way requests' own adapter
        # does. This adapter speaks to the pool directly, so a header-read
        # timeout (a model that had not started answering within 20 s) used
        # to escape as a RAW urllib3 ReadTimeoutError: the pool's "timeout
        # → next model" rule (requests.Timeout) did not match it, the error
        # climbed out of pool.chat into the lane and printed "review
        # failed" / "enrich failed" — the walk stopped at the first hanging
        # provider and the row lost its verdict for the pass.
        from urllib3.exceptions import (ClosedPoolError, ConnectTimeoutError, MaxRetryError,
                                        NewConnectionError, ProtocolError, ReadTimeoutError,
                                        ResponseError, SSLError)
        try:
            resp = pool.urlopen(request.method,
                                u.path + (f"?{u.query}" if u.query else ""),
                                body=request.body,
                                headers=dict(request.headers),
                                redirect=False, assert_same_host=False,
                                preload_content=False, decode_content=False,
                                retries=False,
                                timeout=kwargs.get("timeout") or HTTP_TIMEOUT)
        except (ProtocolError, OSError) as err:
            raise requests.exceptions.ConnectionError(err, request=request)
        except MaxRetryError as err:
            if isinstance(err.reason, ConnectTimeoutError) and not isinstance(err.reason, NewConnectionError):
                raise requests.exceptions.ConnectTimeout(err, request=request)
            if isinstance(err.reason, ResponseError):
                raise requests.exceptions.RetryError(err, request=request)
            raise requests.exceptions.ConnectionError(err, request=request)
        except ClosedPoolError as err:
            raise requests.exceptions.ConnectionError(err, request=request)
        except SSLError as err:
            raise requests.exceptions.SSLError(err, request=request)
        except ReadTimeoutError as err:
            raise requests.exceptions.ReadTimeout(err, request=request)
        return self.build_response(request, resp)


SESSION.mount("https://", _PinnedDNSAdapter())
SESSION.mount("http://", _PinnedDNSAdapter())

# ── The provider pool (a faithful port of ai.js callAIRaw + callAIKeys) ────
# Endpoints, model ladders and failure classes mirror the site's own pool
# (the TESTED table in config.js + the live branches in ai.js). Rotation
# rule (the owner's words: "if 1st is limit reached run the 2nd"):
#   • 429/503/529 (rate limit / overload) → honor Retry-After on that key
#     slot, one backoff retry, then the next key in the chain
#   • 401/402/403 (dead / paywalled key)  → next key (slot marked dead)
#   • 404/400 (model gone)                → next model in the ladder
#   • timeout                             → next model (a hanging model is
#     not a dead endpoint — ai.js v6.19.2 doctrine)
#   • any other error                     → next PROVIDER
# Two consecutive provider failures park it for 90s so the healthy
# members keep working (ai.js PROVIDER_COOLDOWN_*).

PROVIDERS = {
    "gemini": {"style": "gemini", "models": [
        "gemini-3.8-flash", "gemini-3.6-flash", "gemini-3.5-flash-lite",
        "gemini-3.1-flash-lite", "gemini-2.5-flash"]},
    "groq": {"url": "https://api.groq.com/openai/v1/chat/completions", "json_mode": True, "models": ["openai/gpt-oss-120b"]},
    # v6.80.0: the Mistral slot moves to Cohere's OpenAI Compatibility API
    # (command-r7b-12-2024 fast → command-a-03-2025 quality anchor). Mistral's
    # free Experiment API was dropped November 2026 (paid, card on file).
    # No json_mode: the compatibility API does not guarantee it on trial keys.
    "cohere": {"url": "https://api.cohere.ai/compatibility/v1/chat/completions",
               "models": ["command-r7b-12-2024", "command-a-03-2025"]},
    "zai": {"url": "https://api.z.ai/api/paas/v4/chat/completions", "models": ["glm-3.5-flash", "glm-5.3-flash"]},
    "puter": {"url": "https://api.puter.com/puterai/openai/v1/chat/completions", "models": ["gpt-5.4-nano", "gemini-3.5-flash-lite", "grok-4.7"]},
    "openrouter": {"url": "https://openrouter.ai/api/v1/chat/completions",
                   # v6.64.15 (external audit): the minimax-m3.1-flash:free
                   # window closed 2026-10-22 — the :free id now 404s. The
                   # base id is the same model at list price.
                   "models": ["minimax/minimax-m3.1-flash", "google/gemma-4-31b-it:free"]},
    # v6.81.0: the Zhipu/BigModel PERMANENT FREE Flash tier — the structural
    # answer to the api.z.ai "Insufficient balance" 429 (same company,
    # separate free-forever platform; open.bigmodel.cn, phone verify, no
    # card). glm-4.7-flash leads; a 404/400 walks the ladder.
    "bigmodel": {"url": "https://open.bigmodel.cn/api/paas/v4/chat/completions",
                 "models": ["glm-4.7-flash", "glm-4.5-flash", "glm-4.6v-flash"]},
    # v6.81.0: the Gonka Broker open-source catalog — ≥1M tokens/month
    # refreshed on the 1st (proxy.gonkabroker.com/v1, gnk-prx-… keys, no
    # card). Catalog ids are Owner/Model strings; a 404 walks the ladder.
    "gonka": {"url": "https://proxy.gonkabroker.com/v1/chat/completions",
              "models": ["MiniMaxAI/MiniMax-M2.7", "deepseek-ai/DeepSeek-V4-Flash", "MiniMaxAI/MiniMax-M3.1-Flash"]},
    # v6.81.0: Alibaba's ModelScope API-Inference — the largest free call
    # quota in the pool (2,000 requests/day; phone-verify signup, often a
    # Chinese number, no card). Catalog ids are Owner/Model strings.
    "modelscope": {"url": "https://api-inference.modelscope.cn/v1/chat/completions",
                   "models": ["Qwen/Qwen3.8-27B", "Qwen/Qwen3.5-35B-A3B", "ZhipuAI/GLM-5.2"]},
    # v6.81.0: the Inpherio community Free* lane — UK decentralized GPU/Mac
    # hosts, verified email only, no card, 25 free calls/day (the free
    # traffic yields to paid traffic, so the ladder walks carry churn).
    "inpherio": {"url": "https://inpherio.co.uk/v1/chat/completions",
                 "models": ["qwen3:8b", "gemma4:12b"]},
    # v6.81.0: the BazaarLink AI gateway's zero-cost lane — auto:free runs
    # at ordinary daily limits for unpaid accounts (api.bazaarlink.ai/v1,
    # sk-bl-… keys, trial credits at signup, no card). The gateway rotates
    # its own free models behind the alias, so the id is pinned.
    "bazaarlink": {"url": "https://api.bazaarlink.ai/v1/chat/completions",
                   "models": ["auto:free"]},
    # v6.80.0: the overflow member — 2M tokens/day free on vikasit-nova
    # (the family's ONLY free model; flash/coder/fast/max are per-token
    # paid, so the ladder pins Nova alone).
    "vikasit": {"url": "https://api.vikasit.ai/v1/chat/completions", "models": ["vikasit-nova"]},
    "nvidia": {"url": "https://integrate.api.nvidia.com/v1/chat/completions", "max_tokens": 2048,
               "models": ["nvidia/nemotron-3.5-bolt-e4b", "poolside/laguna-xs-2.1", "nvidia/nemotron-3-ultra-550b-a55b"]},
}
# v6.81.0 lineup: gemini → groq → cohere → zai → puter → openrouter →
# bigmodel → gonka → modelscope → inpherio → bazaarlink → vikasit →
# nvidia (sambanova retired — the platform now requires a card + prepaid
# credits; the v6.10 money rule).
PROVIDER_ORDER = ["gemini", "groq", "cohere", "zai", "puter", "openrouter", "bigmodel", "gonka", "modelscope", "inpherio", "bazaarlink", "vikasit", "nvidia"]
PROVIDER_COOLDOWN_AFTER = 2
PROVIDER_COOLDOWN_MS = 90 * 1000
GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={key}"

EXTRACT_SYSTEM = "You output only valid JSON. No prose, no markdown fences."
# NOTE: literal JSON braces are DOUBLED ({{ }}) so .format() leaves them
# alone — the live 2026-11-24 run crashed with KeyError: '"title"' because
# the single braces collided with the {categories}/{raw} placeholders.
EXTRACT_USER = (
    "Extract the job posting fields from the raw text below. Reply with ONLY a JSON object:\n"
    '{{"title": string (<=120 chars), "company": string (<=80 chars), "location": string (<=90 chars), '
    '"salary": string (<=40 chars, empty if unknown), "category": one of the categories below, '
    '"tags": array of up to 8 short skill strings}}\n'
    "Every value must be in ENGLISH (translate Arabic/French/other source languages).\n"
    "Category must be exactly one of: {categories}.\n"
    "The posting's own text is carried separately — do NOT summarize, rewrite or translate it.\n"
    "Raw text:\n{raw}"
)
# v6.77.0 — THE REVIEW PROMPT. The AI reads a candidate and says whether it
# is a real vacancy. It can only refuse a row: an 'ok' verdict never waves a
# row past the deterministic rules (words, language, link), it only lifts the
# word floor from 200 to 120 for aggregator-sourced rows. 'When in doubt,
# reject' is the standing instruction — a false refusal costs one row; a
# false acceptance costs a policy strike.
REVIEW_SYSTEM = "You output only valid JSON. No prose, no markdown fences."
REVIEW_USER = (
    "You review candidate job listings before they are published. For each candidate decide: "
    "is this a REAL, current, individual job vacancy a person can apply to?\n"
    "Reject (kind is one of not_a_job, scam, mlm, pay_to_apply, adult, gambling, drugs, weapons, "
    "hate, illegal, other) when the candidate is any of: a course, training or certification ad; "
    "a generic careers page with no specific role; a staffing-agency bait listing; a duplicated or "
    "syndicated spam post; an offer that charges the applicant; gambling, adult or illegal work; "
    "a job board landing page rather than one posting; or anything you cannot verify as one real "
    "vacancy. When in doubt, reject.\n"
    "Reply with ONLY a JSON object mapping each id to a verdict:\n"
    '{{"<id>": {{"verdict": "ok"|"reject", "kind": "job" when ok, else the kind above}}}}\n'
    "Candidates (id, title, company, apply host, the posting's own text):\n{rows}"
)


def guess_category(title: str, extra: str = "") -> str:
    """Map a title (+ optional feed category string) to a site category."""
    text = (title + " " + extra).lower()
    for cat, keywords in CATEGORY_KEYWORDS.items():
        if any(k in text for k in keywords):
            return cat
    return "Other"


def host_of(url: str) -> str:
    from urllib.parse import urlsplit
    try:
        return (urlsplit(str(url or "").strip()).hostname or "").lower().rstrip(".") or ""
    except ValueError:
        return ""


def redirect_hop(url: str) -> str:
    """v6.77.0 — the hop host a link goes through, or '' when the link is a
    source page. Mirrors listing_standard.js REDIRECT_HOP_HOSTS (plus the
    google.com/url redirector)."""
    host = host_of(url)
    if not host:
        return ""
    for h in REDIRECT_HOP_HOSTS:
        if host == h or host.endswith("." + h):
            return host
    if (host == "google.com" or host.endswith(".google.com")) and re.match(r"https?://[^/]+/url[?/]", str(url)):
        return host
    return ""


def employer_controlled(url: str) -> bool:
    """v6.77.0 — True when the page behind the link is one the EMPLOYER
    controls: an ATS board, or a domain that is neither an aggregator nor a
    redirect hop. v6.79.1 — PARITY WITH listing_standard.js
    employerControlledUrl, exactly: the edge's companySiteFromUrl REFUSES
    jobs./careers./boards./apply./portal. hosts as "subdomain noise" and
    applies SITE_BLOCKLIST unconditionally, and this mirror must answer
    what the edge answers (the first live run under the standard shipped
    ~139 unreviewed rows whose links sat on jobs./boards. hosts; the edge
    refused every one as not_reviewed and the whole batch 400'd). The
    v6.77.0 comment claimed the edge "makes a jobs./careers. subdomain
    exception" — read backwards: the exception is in the ATS list
    (boards.greenhouse.io, jobs.lever.co), not in companySiteFromUrl."""
    host = host_of(url)
    if not host or redirect_hop(url):
        return False
    for h in ATS_HOSTS:
        if host == h or host.endswith("." + h):
            return True
    for h in AGGREGATOR_HOSTS:
        if host == h or host.endswith("." + h):
            return False
    # companySiteFromUrl's own shape checks: a real dotted public host,
    # 5-100 characters, a 2+-letter a-z TLD — and NOT jobs./careers./
    # boards./apply./portal. subdomain noise. A host that fails any of
    # those is not a page the edge will ever call employer-controlled.
    if len(host) < 5 or len(host) > 100:
        return False
    tld = host.rsplit(".", 1)[-1]
    if len(tld) < 2 or not tld.isalpha():
        return False
    if host.startswith(("jobs.", "careers.", "boards.", "apply.", "app.",
                       "portal.", "career.", "vacancies.", "recruit.",
                       "recruiting.", "jobs2.")):
        return False
    return True


def html_to_text(raw: str) -> str:
    """v6.77.0 — HTML to plain text with paragraph breaks kept: block
    closers and <br> become newlines, entities decode AFTER the tags strip,
    and the whole is capped at STANDARD_DESC_CAP. The stored description on
    the site is built from exactly this shape — a posting's paragraphs must
    survive to the page."""
    if not raw:
        return ""
    text = str(raw)
    text = re.sub(r"<script[\s\S]*?</script>", " ", text, flags=re.I)
    text = re.sub(r"<style[\s\S]*?</style>", " ", text, flags=re.I)
    text = re.sub(r"<br\s*/?>", "\n", text, flags=re.I)
    text = re.sub(r"</(?:p|div|li|h[1-6]|ul|ol|section|article|tr|blockquote)>", "\n", text, flags=re.I)
    text = re.sub(r"<li[^>]*>", "\n* ", text, flags=re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    text = html.unescape(text)
    text = re.sub(r"\r\n?", "\n", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()[:STANDARD_DESC_CAP]


def word_count(text: str) -> int:
    return len((text or "").split()) if (text or "").strip() else 0


def looks_english(text: str) -> bool:
    """v6.77.0 — the board's language gate (mirrors listing_standard.js
    looksEnglish): Latin-script dominant and enough function-word hits. A
    posting in another language is refused, not machine-translated — the
    translation lane the v6.16.2 doctrine ran is retired for new rows."""
    if not text:
        return False
    tokens = re.findall(r"[a-zA-Z][a-zA-Z'’-]*", text)
    if not tokens:
        return False
    hits = sum(1 for t in tokens if t.lower() in ENGLISH_STOPWORDS)
    return hits / len(tokens) >= ENGLISH_MIN_SHARE


def clean(text, limit: int) -> str:
    """Strip HTML tags + collapse whitespace, cap length."""
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    # v6.37.3 — DECODE entities, never delete them: the old
    # re.sub(r"&[a-z#0-9]+;", " ") ate the character entirely
    # ("Research &amp; Development" → "Research Development"). Tags
    # strip FIRST, entities decode after — the reverse order would
    # re-create tags from &lt;b&gt; and strip real text.
    text = html.unescape(text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


def country_from_location(location: str) -> str:
    """Derive a country hint from a free-text location (the site runs the
    real normalizeCountry pass server-side; this only pre-hints it)."""
    if not location:
        return "GLOBAL"
    low = location.lower()
    if "worldwide" in low or "anywhere" in low:
        return "GLOBAL"
    return location.strip()[:90]


def extract_json(text: str):
    """Tolerant JSON object extraction (models wrap fences despite the
    prompt). Returns a dict or None."""
    if not text:
        return None
    text = re.sub(r"^```(?:json)?|```$", "", text.strip(), flags=re.M).strip()
    try:
        v = json.loads(text)
        if isinstance(v, dict):
            return v
    except Exception:  # noqa: BLE001 — fall through to brace scan
        pass
    start, depth = -1, 0
    for i, ch in enumerate(text):
        if ch == "{":
            if depth == 0:
                start = i
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0 and start >= 0:
                try:
                    v = json.loads(text[start:i + 1])
                    if isinstance(v, dict):
                        return v
                except Exception:  # noqa: BLE001
                    start = -1
    return None


class ProviderPool:
    """The site's multi-key provider pool, in Python. chains comes from
    the config channel ({provider: [key1, key2, ...]})."""

    def __init__(self, chains: dict | None):
        self.chains = {p: [k for k in ks if k] for p, ks in (chains or {}).items() if ks}
        self.pos: dict[str, int] = {}            # sticky slot (last that answered)
        self.key_cooldown: dict[tuple, float] = {}   # (pid, slot) -> epoch until
        self.provider_cooldown: dict[str, float] = {}
        self.fails: dict[str, int] = {}
        self.retired_models: set[tuple] = set()  # (pid, model) retired this run
        # v6.82.0 — the marathon ledger. `marathon` arms exhaustion: a
        # provider parked EXHAUST_AFTER_PARKS times over the run is spent for
        # the rest of the run; a monthly-quota provider stops at its
        # RUN_CALL_CAPS share (both modes).
        self.marathon = False
        self.parks: dict[str, int] = {}
        self.retired: set[str] = set()
        self.retire_reason: dict[str, str] = {}
        self.stats = {p: {"calls": 0, "ok": 0, "rate_limited": 0, "key_errors": 0,
                          "parked": False, "slots": {}} for p in PROVIDER_ORDER}
        # v6.35.0 — audit H9: "parallel" is a pseudo-provider (the web-search
        # discovery lane, not a chat model), so it never rode PROVIDER_ORDER —
        # but source_parallel reaches into stats["parallel"] / _slot("parallel")
        # on the first 429/503/401/403, a KeyError that killed the whole
        # discovery feed for the run (429s are routine on these shared keys).
        # Seed it here like any other provider.
        self.stats["parallel"] = {"calls": 0, "ok": 0, "rate_limited": 0,
                                  "key_errors": 0, "parked": False, "slots": {}}
        self.enrich = {"calls": 0, "ok": 0}
        self.polish = {"calls": 0, "ok": 0, "dead_models": []}
        # v6.77.0 — the review lane's counters (the polish lane is retired).
        self.review = {"calls": 0, "ok": 0, "reject": 0, "unreviewed": 0}
        # The provider that answered the last chat() call (its id is what a
        # review verdict's `by` must name — "pool" is not a provider).
        self.answered_by: str | None = None

    # -- slot bookkeeping ---------------------------------------------------
    def _slot(self, pid: str, idx: int) -> dict:
        return self.stats[pid]["slots"].setdefault(str(idx + 1), {"ok": 0, "rate_limited": 0, "dead": False})

    def _retry_after(self, resp) -> float:
        """Retry-After (seconds or HTTP-date), capped — never trust a
        provider's 3600s header past KEY_COOLDOWN_CAP_S."""
        raw = (resp.headers.get("Retry-After") or "").strip()
        until = 0.0
        if raw:
            try:
                until = time.time() + min(float(raw), KEY_COOLDOWN_CAP_S)
            except ValueError:
                try:
                    dt = datetime.strptime(raw, "%a, %d %b %Y %H:%M:%S %Z").replace(tzinfo=timezone.utc)
                    until = min(dt.timestamp(), time.time() + KEY_COOLDOWN_CAP_S)
                except Exception:  # noqa: BLE001 — unparseable header: default cooldown
                    until = 0.0
        return until

    # -- one provider call: model ladder + failure classification ----------
    def _call(self, pid: str, key: str, idx: int, system: str, user: str,
              want_json: bool, deadline: float) -> str | None:
        spec = PROVIDERS[pid]
        st, slot = self.stats[pid], self._slot(pid, idx)
        for model in spec["models"]:
            if (pid, model) in self.retired_models:
                continue
            backoff_done = False
            while True:  # one backoff retry on the rate-limit class
                if time.time() > deadline:
                    return None
                st["calls"] += 1
                try:
                    if pid == "gemini":
                        resp = SESSION.post(
                            GEMINI_URL.format(model=model, key=key),
                            json={"contents": [{"role": "user", "parts": [{"text": system + "\n\n" + user}]}],
                                  "generationConfig": {"temperature": 0.1, "maxOutputTokens": 4096,
                                                       **({"response_mime_type": "application/json"} if want_json else {})}},
                            timeout=20)
                    else:
                        body = {"model": model,
                                "messages": [{"role": "system", "content": system},
                                             {"role": "user", "content": user}],
                                "temperature": 0.1}
                        if spec.get("json_mode") and want_json:
                            body["response_format"] = {"type": "json_object"}
                        if spec.get("max_tokens"):
                            body["max_tokens"] = spec["max_tokens"]
                        resp = SESSION.post(spec["url"], json=body,
                                            headers={"authorization": f"Bearer {key}",
                                                     "content-type": "application/json"}, timeout=20)
                except requests.Timeout:
                    # a hanging model is not a dead endpoint — next model
                    break
                except requests.RequestException:
                    return None  # endpoint-level: another key cannot fix it
                if resp.status_code in (429, 503, 529):
                    st["rate_limited"] += 1
                    slot["rate_limited"] += 1
                    until = self._retry_after(resp)
                    if until:
                        self.key_cooldown[(pid, idx)] = until
                    if not backoff_done and pid != "nvidia":
                        backoff_done = True
                        # v6.37.3 — honor the server's Retry-After on the
                        # immediate retry too (it was stored for later walks,
                        # but the retry slept a flat 800ms anyway and re-hit
                        # a key the server had just parked). Bounded at 20s
                        # inline; a longer park rotates to the next key NOW
                        # instead of burning the run's AI wall clock.
                        wait = max(0.8, until - time.time()) if until else 0.8
                        if wait > 20:
                            return None  # rotate — too long to wait inline
                        time.sleep(wait)  # one backoff retry (ai.js v6.3.1)
                        continue
                    return None  # rotate to the next key
                if resp.status_code in (401, 402, 403):
                    st["key_errors"] += 1
                    slot["dead"] = True
                    return None  # dead/paywalled key — next key
                if resp.status_code in (400, 404):
                    self.retired_models.add((pid, model))
                    break  # model gone — next model in the ladder
                if resp.status_code != 200:
                    return None  # other HTTP — next provider
                try:
                    data = resp.json()
                except Exception:  # noqa: BLE001 — bad body: next provider
                    return None
                if pid == "gemini":
                    parts = (((data.get("candidates") or [{}])[0].get("content") or {}).get("parts")) or []
                    text = "".join(p.get("text") or "" for p in parts).strip()
                else:
                    text = (((data.get("choices") or [{}])[0].get("message") or {}).get("content") or "").strip()
                if text:
                    st["ok"] += 1
                    slot["ok"] += 1
                    return text
                return None  # empty response — next provider
        return None

    # -- v6.82.0: the run's retirement ledger -------------------------------
    def _retire(self, pid: str, why: str) -> None:
        """Take a provider out of the walk for the rest of the run."""
        self.retired.add(pid)
        self.retire_reason[pid] = why

    def exhausted_all(self) -> bool:
        """True when no configured provider is left in the walk."""
        return not any(self.chains.get(p) and p not in self.retired for p in PROVIDER_ORDER)

    def ai_summary(self) -> dict:
        """The run report's per-provider spend (providers that were called)."""
        out = {}
        for p in PROVIDER_ORDER:
            s = self.stats[p]
            if not s["calls"]:
                continue
            out[p] = {"calls": s["calls"], "ok": s["ok"], "rate_limited": s["rate_limited"],
                      "exhausted": p in self.retired}
        return out

    # -- the walk: providers → keys (sticky start) → models ----------------
    def chat(self, system: str, user: str, want_json: bool = False,
             deadline: float | None = None) -> str | None:
        if not self.chains:
            return None
        if deadline is None:
            deadline = time.time() + AI_BUDGET_S
        now = time.time()
        for pid in PROVIDER_ORDER:
            chain = self.chains.get(pid)
            if not chain or pid in self.retired:
                continue
            cap = RUN_CALL_CAPS.get(pid)
            if cap is not None and self.stats[pid]["calls"] >= cap:
                self._retire(pid, "run_cap")
                continue
            if self.provider_cooldown.get(pid, 0) > now:
                self.stats[pid]["parked"] = True
                continue
            start = self.pos.get(pid, 0) % len(chain)
            answered = False
            for ki in range(len(chain)):
                if time.time() > deadline:
                    return None
                idx = (start + ki) % len(chain)
                if self.key_cooldown.get((pid, idx), 0) > time.time():
                    continue
                text = self._call(pid, chain[idx], idx, system, user, want_json, deadline)
                if text is not None:
                    self.pos[pid] = idx
                    self.fails[pid] = 0
                    answered = True
                    self.answered_by = pid
                    return text
            if not answered:
                self.fails[pid] = self.fails.get(pid, 0) + 1
                if self.fails[pid] >= PROVIDER_COOLDOWN_AFTER:
                    # v6.53.0 (X1): time.time() is SECONDS — adding the
                    # millisecond constant parked a provider for 25 hours.
                    self.provider_cooldown[pid] = time.time() + PROVIDER_COOLDOWN_MS / 1000.0
                    self.stats[pid]["parked"] = True
                    # v6.82.0 — a marathon counts the parks: a provider that
                    # keeps landing here has nothing left for this run.
                    if self.marathon:
                        self.parks[pid] = self.parks.get(pid, 0) + 1
                        if self.parks[pid] >= EXHAUST_AFTER_PARKS:
                            self._retire(pid, "exhausted")
        return None

    def report(self) -> dict:
        providers = {p: s for p, s in self.stats.items() if s["calls"] or s["parked"]}
        return {"providers": providers, "polish": self.polish, "enrich": self.enrich,
                "review": self.review, "at": int(time.time() * 1000)}


# ── v6.77.0 — THE REVIEW LANE (the polish lane's replacement) ─────────────
# The old polish lane rewrote descriptions the site no longer accepts: a
# machine-written 80-word paragraph is exactly what Google's "low-value
# content" rejection named. The AI's job for a new row is now REVIEW —
# is this a real vacancy? — and the posting's own text ships unmodified.
# The CF REST lane and its model ladder are retired with it; CF_ACCOUNT_ID/
# CF_API_TOKEN stay read (a stale secret never crashes the run) but unused.

_dead_models: set[str] = set()  # kept in the report shape (always empty now)


def _review_candidates(rows: list[dict], pool: ProviderPool, deadline: float) -> dict:
    """One batched AI review. `rows` are candidate dicts (job + _id). Returns
    {id: {"verdict": "ok"|"reject", "kind": str, "by": provider_id}} — ids
    missing from the answer are UNREVIEWED (the row waits for the next run;
    the verdict that waved it through is never guessed). A provider that
    answered nothing returns {}; so does one the edge would not accept as the
    author of a review (the verdict is then worthless there)."""
    pool.answered_by = None
    if not rows or not pool.chains:
        return {}
    lines = []
    for r in rows:
        snippet = html_to_text(r.get("description") or "").replace("\n", " ")
        lines.append(f'id {r["_id"]} · title: {r["title"][:90]}\n'
                     f'company: {r["company"][:60]} · apply host: {host_of(r["url"])}\n'
                     f'text: {snippet[:700]}')
    pool.review["calls"] += 1
    text = pool.chat(REVIEW_SYSTEM,
                     REVIEW_USER.format(rows="\n\n".join(lines)),
                     want_json=True, deadline=deadline)
    if not text:
        return {}
    by = pool.answered_by
    if by not in REVIEW_PROVIDERS:
        return {}
    data = extract_json(text)
    if not isinstance(data, dict):
        return {}
    out = {}
    for rid, v in data.items():
        if not isinstance(v, dict):
            continue
        verdict = v.get("verdict")
        kind = str(v.get("kind") or "").lower()
        if verdict == "ok" and kind == "job":
            out[str(rid)] = {"verdict": "ok", "kind": "job", "by": by}
        elif verdict == "reject" and re.fullmatch(r"[a-z_]{1,24}", kind):
            out[str(rid)] = {"verdict": "reject", "kind": kind, "by": by}
    return out


# ── Shared fetch / parse helpers ───────────────────────────────────────────

# A browser UA for the one-shot 403 retry — some feeds (wadifa-info.com)
# sit behind a Cloudflare challenge that hard-blocks the scraper UA but
# lets a plain browser UA through. One retry only: a real JS challenge
# can never be solved here, and hammering it just earns an IP block.
BROWSER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


# ── v6.53.0 (F13): the outbound SSRF wall ──────────────────────────────────
# A feed URL is DATA (sources.json, the dashboard feed list, a redirect
# target). Before this wall the scraper fetched any scheme, followed
# redirects blindly, accepted whatever the resolver answered (127.0.0.1,
# 10.x, 169.254.169.254) and buffered whole bodies. Every request now goes
# through safe_url() — http(s) only, port 80/443, no credentials in the
# URL, no private / reserved / local target, DNS answer checked — redirects
# are followed BY HAND (each hop re-validated, at most MAX_REDIRECTS) and
# the body is read under MAX_BODY_BYTES.
# v6.82.1 — 4 MiB -> 16 MiB: the greenhouse-stripe board (content=true —
# every posting with its full description) answers ~5 MiB and failed every
# run with "response exceeds 4194304 bytes". The bound stays a bound: a
# 16 MiB buffer on the runner is nothing, and a stream past it is still
# cut off and refused.
MAX_BODY_BYTES = 16 * 1024 * 1024
MAX_REDIRECTS = 3
SAFE_PORTS = (80, 443)


def _resolve_public(host: str) -> bool:
    """True only when EVERY address `host` resolves to is globally routable.
    Checking the answer (not just the spelling) is what refuses a public
    name that resolves to a private address."""
    import ipaddress
    import socket
    try:
        infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
    except Exception:
        return False
    if not infos:
        return False
    for info in infos:
        try:
            if not ipaddress.ip_address(info[4][0]).is_global:
                return False
        except ValueError:
            return False
    return True


# The resolver sits behind a module name so the offline battery can pin it.
DNS_RESOLVER = _resolve_public


def safe_url(url) -> str:
    """Return the normalized URL when it is a public http(s) target on port
    80/443 with no embedded credentials; raise ValueError otherwise."""
    import ipaddress
    from urllib.parse import urlsplit, urlunsplit
    u = urlsplit(str(url or "").strip())
    if u.scheme not in ("http", "https"):
        raise ValueError(f"blocked url: scheme {u.scheme!r} is not http(s)")
    if not u.hostname:
        raise ValueError("blocked url: no host")
    try:
        port = u.port
    except ValueError:
        raise ValueError("blocked url: bad port")
    if port is not None and port not in SAFE_PORTS:
        raise ValueError(f"blocked url: port {port} is not 80/443")
    if u.username or u.password:
        raise ValueError("blocked url: credentials in the url")
    host = u.hostname.lower().rstrip(".")
    if host == "localhost" or host.endswith((".localhost", ".local", ".internal", ".home.arpa")):
        raise ValueError("blocked url: local hostname")
    labels = host.split(".")
    numish = re.compile(r"^(?:\d+|0x[0-9a-f]+|0[0-7]+)$")
    if len(labels) <= 4 and all(numish.match(x) for x in labels):
        # 2130706433 / 0x7f000001 / 0177.0.0.1 — loopback in another radix
        raise ValueError("blocked url: numeric host form")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        if not ip.is_global:
            raise ValueError("blocked url: private or reserved address literal")
    elif not DNS_RESOLVER(host):
        raise ValueError("blocked url: host does not resolve to a public address")
    return urlunsplit((u.scheme, u.netloc, u.path, u.query, u.fragment))


def _redact_urls(text) -> str:
    """v6.53.0 (X2): an exception string can carry the whole request URL,
    query string included — and signed feeds put credentials there
    (?api_key=..., X-Amz-Signature=...). Every http(s) token is cut at its
    first ? or # before the text reaches a log or the failure report."""
    return re.sub(r"(https?://[^\s?#]*)[?#][^\s]*", r"\1", str(text))


def _bound_body(r):
    """Read at most MAX_BODY_BYTES of the body onto the response. A bigger
    body closes the connection and raises ValueError: the scraper never
    buffers an unbounded answer. Test doubles without iter_content carry
    their own body and pass through untouched."""
    it = getattr(r, "iter_content", None)
    if not callable(it):
        return r
    buf = bytearray()
    total = 0
    for chunk in it(65536):
        total += len(chunk)
        if total > MAX_BODY_BYTES:
            try:
                r.close()
            except Exception:
                pass
            raise ValueError(f"response exceeds {MAX_BODY_BYTES} bytes")
        buf.extend(chunk)
    try:
        r._content = bytes(buf)
    except Exception:
        pass
    return r


def _fetch_validated(url: str, params: dict | None = None, headers: dict | None = None):
    """GET a validated public URL, following redirects by hand: every hop
    goes through safe_url() again and an unsafe hop is never fetched.
    Returns the final response with a bounded body."""
    from urllib.parse import urljoin
    target = safe_url(url)
    for _hop in range(MAX_REDIRECTS + 1):
        r = SESSION.get(target, timeout=HTTP_TIMEOUT, params=params,
                        allow_redirects=False, stream=True, headers=headers)
        if 300 <= r.status_code < 400:
            loc = (getattr(r, "headers", None) or {}).get("Location") or ""
            if not loc:
                raise ValueError(f"redirect {r.status_code} without a Location header")
            nxt = safe_url(urljoin(target, loc))   # unsafe hop → ValueError, never fetched
            try:
                r.close()
            except Exception:
                pass
            target, params = nxt, None   # the Location carries its own query
            continue
        return _bound_body(r)
    raise ValueError(f"more than {MAX_REDIRECTS} redirects")


def _get_with_ua_retry(url: str, params: dict | None = None):
    """GET with the scraper UA; on a 403, one retry with a browser UA.
    Returns the LAST response either way (raise_for_status is the
    caller's call — the error message should name the real status).
    v6.53.0 (F13): every request rides _fetch_validated (the SSRF wall)."""
    r = _fetch_validated(url, params)
    if r.status_code == 403:
        r2 = _fetch_validated(url, params, {"User-Agent": BROWSER_UA})
        if r2.status_code == 200:
            print(f"    {_redact_urls(url)[:60]}: 403 under the scraper UA — fetched with a browser UA", file=sys.stderr)
            return r2
        # still blocked → a real challenge; report it as what it is
        if "just a moment" in r2.text[:2000].lower() or "cloudflare" in r2.text[:2000].lower():
            raise requests.HTTPError(
                f"403 Cloudflare challenge (browser UA blocked too — the site "
                f"requires a JS-capable client; remove this source or proxy it)", response=r2)
        return r2
    return r


def fetch_json(url: str, params: dict | None = None):
    r = _get_with_ua_retry(url, params)
    r.raise_for_status()
    return r.json()


def fetch_text(url: str) -> str:
    r = _get_with_ua_retry(url)
    r.raise_for_status()
    return r.text


def is_fresh(iso_date) -> bool:
    """Accept 'now' or a date within PUBLISHED_WITHIN_DAYS (feeds mix
    ISO-8601, RFC-822 and epoch formats)."""
    if not iso_date:
        return True
    text = str(iso_date).strip()
    try:
        if text.isdigit():
            dt = datetime.fromtimestamp(int(text) / (1000 if len(text) > 10 else 1), tz=timezone.utc)
        else:
            try:
                dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError:
                # v6.35.1 — external-audit finding: RFC-822/RSS dates
                # ("Wed, 12 Nov 2026 08:00:00 GMT") used to fall into the
                # unparseable-admit path, so feeds publishing them had
                # their real (often stale) ages ignored entirely.
                dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        age_days = (datetime.now(timezone.utc) - dt).days
        # v6.35.1 — external-audit finding: future-dated rows passed the
        # check (a negative age is ≤ any bound). More than 7 days ahead
        # is a feed clock error — stale by policy, not "freshest ever".
        if age_days < -7:
            return False
        return age_days <= PUBLISHED_WITHIN_DAYS
    except Exception:  # noqa: BLE001 — unparseable dates stay admitted
        # (deliberate policy: feeds frequently carry garbage dates, and
        # rejecting them would drop whole legitimate sources; the two
        # real gaps — RFC-822 support and the future bound — are closed
        # above.)
        return True


def valid_http_url(url) -> bool:
    """v6.64.15 (external-audit finding 5): `url.startswith("http")`
    accepted malformed schemes (httpx://) and schemeless junk with an
    http prefix. A job URL must parse with a real http/https scheme, a
    dotted public-style hostname and no embedded credentials."""
    from urllib.parse import urlsplit
    try:
        u = urlsplit(str(url or "").strip())
    except ValueError:
        return False
    host = (u.hostname or "").lower().rstrip(".")
    return (
        u.scheme in ("http", "https")
        and bool(host) and "." in host
        and not (u.username or u.password)
    )


def map_job(title, company, url, location="", description="", salary="", tags=None,
            category_hint="", date=None, review=None, structured=None) -> dict | None:
    """v6.77.0 — the row carries the SOURCE'S OWN TEXT (whole, capped at
    STANDARD_DESC_CAP) and nothing the AI wrote: no summary, no rewritten
    paragraph, no title fallback. A redirect-hop link yields nothing — such
    a row ships nothing rather than a page Google cannot attribute. `review`
    is the AI verdict ({v:1, verdict, kind, by}) when one was obtained;
    `structured` carries addressCountry / dates lifted from the source
    page's own JobPosting JSON-LD, if the page was fetched."""
    title, company, url = clean(title, 120), clean(company, 80), (url or "").strip()
    if not (title and company and valid_http_url(url)):
        return None
    if redirect_hop(url):
        return None
    if date is not None and not is_fresh(date):
        return None
    desc = html_to_text(description)
    if structured:
        # the page's own structured data fills what the feed lacked
        if structured.get("country") and not (location or "").strip():
            location = structured["country"]
    return {
        "title": title,
        "company": company,
        "url": url,
        "location": clean(location, 90) or "Worldwide",
        "country_code": country_from_location(location),
        "category": guess_category(title, category_hint),
        "description": desc,
        "salary_range": clean(salary, 40) or "N/A",
        "tags": [clean(t, 30) for t in (tags or []) if clean(t, 30)][:8],
        # the review verdict rides the row to the edge's standard gate
        **({"review": review} if review else {}),
    }


def raw_item(title="", company="", url="", location="", description="",
             salary="", tags=None, category_hint="", date=None) -> dict:
    """A pre-map row: company may be empty (the messy-source case) — main()
    sends those through the AI enrich lane instead of dropping them."""
    return {"title": title or "", "company": company or "", "url": (url or "").strip(),
            "location": location or "", "description": description or "",
            "salary": salary or "", "tags": tags or [], "category_hint": category_hint or "",
            "date": date}


# The edge's URL-slug company logic (feed.js v6.1): ATS boards and
# LinkedIn company pages carry the employer in the URL slug.
SLUG_COMPANY_RES = [
    re.compile(r"linkedin\.com/company/([a-z0-9-]{2,60})", re.I),
    re.compile(r"boards\.greenhouse\.io/([a-z0-9-]{2,60})", re.I),
    re.compile(r"jobs\.lever\.co/([a-z0-9-]{2,60})", re.I),
    re.compile(r"jobs\.ashbyhq\.com/([a-z0-9-]{2,60})", re.I),
    re.compile(r"/companies/([a-z0-9-]{2,60})/", re.I),
]


def slug_company(url: str) -> str:
    for rx in SLUG_COMPANY_RES:
        m = rx.search(url or "")
        if m:
            return " ".join(w[:1].upper() + w[1:] for w in m.group(1).split("-"))[:80]
    return ""


def split_title_company(title: str) -> tuple[str, str]:
    """Structural company fallbacks when neither feed metadata nor the URL
    slug named one (the edge pipeline sends these to AI extraction; here
    the deterministic patterns run FIRST so only truly messy rows pay AI
    budget):
      1. 'Company: Role'   — the WWR/Himalayas/aggregator convention
      2. 'Role at Company' — rwfa's convention ('Product Engineer at
         SafetyWing'); requires a real company-shaped tail (2-4 words,
         no location/remote noise) so 'Engineer at Remote Company in
         Morocco' splits at the LAST clean 'at', not the first noise one.
    Returns (company, title) — ('' , title) when nothing splits."""
    if ":" in title:
        head, tail = title.split(":", 1)
        if 1 < len(head.strip()) <= 60 and len(tail.strip()) > 3:
            return head.strip(), tail.strip()
    # 'Role at Company' — try the LAST ' at ' whose tail looks like a
    # company name (short, capitalized word(s), no location/remote words).
    noise = ("remote", "anywhere", "worldwide", "home", "office", "hiring",
             "full-time", "part-time", "contract", "freelance", "in ", "for ")
    parts = title.split(" at ")
    for i in range(len(parts) - 1, 0, -1):
        tail = parts[i].strip().rstrip(".,;!")
        words = tail.split()
        if 1 <= len(words) <= 4 and 2 < len(tail) <= 48:
            if any(w[0].isupper() for w in words) and not any(n in tail.lower() for n in noise):
                role = " at ".join(parts[:i]).strip()
                if len(role) > 3:
                    return tail, role
    return "", title


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].lower()


def _rss_items_et(root):
    """Strict-XML item walk (the fast path for well-formed feeds)."""
    meta_tags = ("region", "country", "state", "city", "location", "salary",
                 "type", "company", "skills")
    # v1.x — the publish-date family (RSS pubDate, Atom published/updated,
    # namespaced dc:date — _local strips the prefix). The whole RSS family
    # used to yield date=None, so the 60-day freshness gate was DEAD for
    # every feed-shaped source (stale postings ingested as "newest": the
    # edge stamps created_at=now). is_fresh admits unparseable dates, so
    # garbage-date feeds keep working.
    # (Back-ported to the private repo with v6.77.0: this fix and the two
    # below had been applied to the public cron repo's copy only.)
    date_tags = ("pubdate", "published", "updated", "date")
    items = []
    for el in root.iter():
        if _local(el.tag) not in ("item", "entry"):
            continue
        pick, meta, categories = {}, {}, []
        link = ""
        item_date = ""
        for child in el:
            name = _local(child.tag)
            txt = (child.text or "").strip() if child.text else ""
            if name == "link":
                link = txt or child.attrib.get("href", "") or link
            elif name in date_tags and not item_date:
                item_date = txt  # first publish-ish tag wins (pubDate > updated)
            elif name in ("description", "summary", "content"):
                pick.setdefault("description", html.unescape(txt))
            elif name == "title":
                pick["title"] = html.unescape(txt)
            elif name == "category":
                if txt:
                    categories.append(html.unescape(txt))
            elif name in meta_tags:
                if txt:
                    meta.setdefault(name, html.unescape(txt))
        if link and not link.startswith("http"):
            link = ""
        items.append({"title": pick.get("title", ""), "link": link,
                      "description": pick.get("description", ""),
                      "date": item_date,
                      "meta": {**meta, "categories": categories}})
    return items


def parse_rss_like(text: str):
    """Namespace-tolerant RSS 2.0 / Atom parse — a port of feed.js
    parseRSS: returns (items, channel_title) where each item carries
    title/link/description plus the meta fields the edge folds into the
    extraction text (region/country/state/city/location/salary/type/
    company/skills/categories).

    THE LIVE 2026-11-24 LESSON: realworld feeds ship malformed XML
    (realworkfromanywhere.com's RSS carries an unescaped '&' inside a URL
    attribute — line 109, col 82) and a STRICT parser answers zero items
    for a feed that has 128. The edge's parseRSS is regex-based for
    exactly this reason; the port now walks the same way: strict ET
    first (namespaced fast path), regex block-scan fallback (the edge's
    own grammar) when ET rejects the document."""
    raw = text.encode("utf-8") if isinstance(text, str) else text
    items, channel_title = [], ""
    try:
        root = ET.fromstring(raw)
        items = _rss_items_et(root)
        for el in root.iter():
            if _local(el.tag) == "title" and (el.text or "").strip():
                channel_title = html.unescape((el.text or "").strip())[:120]
                break
        if items or channel_title:
            return items, channel_title
    except ET.ParseError:
        pass  # malformed XML — the regex lane below

    # The edge's regex grammar (feed.js parseRSS): <item>/<entry> blocks,
    # channel title from the first <title> under <channel>, CDATA stripped,
    # entities decoded, Atom link@href accepted.
    def _strip_cdata(s: str) -> str:
        return re.sub(r"^\s*<!\[CDATA\[|\]\]>\s*$", "", s)

    src = raw.decode("utf-8", "replace")
    chan = re.search(r"<channel[\s\S]*?<title[^>]*>([\s\S]*?)</title>", src, re.I)
    channel_title = html.unescape(_strip_cdata(chan.group(1)).strip())[:120] if chan else ""
    meta_tags = ("region", "country", "state", "city", "location", "salary",
                 "type", "company", "skills")
    for block in re.findall(r"<(?:item|entry)[\s\S]*?</(?:item|entry)>", src, re.I):
        def pick(tag, blk=block):
            m = re.search(r"<" + tag + r"[^>]*>([\s\S]*?)</" + tag + ">", blk, re.I)
            return html.unescape(_strip_cdata(m.group(1)).strip()) if m else ""
        link = pick("link")
        if not link:
            m = re.search(r"<link[^>]*href=[\"']([^\"']+)[\"']", block, re.I)
            link = html.unescape(m.group(1)) if m else ""
        if link and not link.startswith("http"):
            link = ""
        # v1.x — the publish date rides the regex lane too (pubDate/
        # published/updated/date; pick() is case-insensitive).
        item_date = pick("pubDate") or pick("published") or pick("updated") or pick("date")
        meta, categories = {}, []
        for tag in meta_tags:
            v = pick(tag)
            if v:
                meta[tag] = v
        for m in re.finditer(r"<category[^>]*>([\s\S]*?)</category>", block, re.I):
            v = html.unescape(_strip_cdata(m.group(1)).strip())
            if v:
                categories.append(v)
        items.append({
            "title": pick("title"),
            "link": link,
            "description": pick("description") or pick("summary") or pick("content"),
            "date": item_date,
            "meta": {**meta, "categories": categories},
        })
    return items, channel_title


def geo_hint_from_channel(channel_title: str) -> str:
    """feed.js v6.1: '…jobs in United States' channel titles are the only
    location signal per-country LinkedIn aggregates carry."""
    m = re.search(r"jobs?\s+in\s+(.{2,40})$", channel_title or "", re.I)
    cand = m and re.sub(r'["|(),].*$', "", m.group(1)).strip()
    if cand and re.fullmatch(r"[a-zA-Z ,]{2,40}", cand):
        return cand
    return ""


# v6.77.0 — labeled_bits is RETIRED: the machine-assembled "Location: … ·
# Type: …" prefix is exactly the glue the old AI prompt re-assembled, and a
# listing page must carry the posting's own text, not a field dump. The
# location/salary/category values still ride their own row fields and the
# row's structured data.


# ── v6.77.0 — the source-page fetch lane ────────────────────────────────────
# A feed item whose own text is too short to describe the role (the RSS
# teasers, the ATS listings that ship no description) gets its source page
# fetched ONCE and its own JobPosting JSON-LD read: the description,
# addressCountry and dates the PUBLISHER wrote. Capped and best-effort —
# a page that 403s or carries no structured data leaves the row as it was
# (it will fail the word floor honestly).
PAGE_FETCH_LIMIT = int(os.environ.get("PAGE_FETCH_LIMIT") or 30)
PAGE_FETCH_BUDGET_S = 45   # wall clock for the whole fetch lane
PAGE_MARK = "\u00A0"       # never in real text — marks a fetched description


def structured_job(page_html: str) -> dict | None:
    """Read the page's own JobPosting JSON-LD. Returns
    {description, country, valid_through, date_posted} or None — only what
    the publisher wrote; nothing is guessed."""
    if not page_html:
        return None
    for m in re.finditer(
            r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>([\s\S]*?)</script>',
            page_html, re.I):
        try:
            node = json.loads(m.group(1).strip())
        except Exception:  # noqa: BLE001 — a broken block is skipped, not fatal
            continue
        nodes = node if isinstance(node, list) else [node]
        for n in nodes:
            if not isinstance(n, dict) or not n.get("@type"):
                continue
            types = n["@type"] if isinstance(n["@type"], list) else [n["@type"]]
            if not any(str(t).lower() == "jobposting" for t in types):
                continue
            loc = n.get("jobLocation") or {}
            if isinstance(loc, list):
                loc = loc[0] if loc else {}
            addr = (loc or {}).get("address") or {}
            if isinstance(addr, list):
                addr = addr[0] if addr else {}
            return {
                "description": html_to_text(str(n.get("description") or "")),
                "country": clean((addr or {}).get("addressCountry"), 60),
                "valid_through": clean(n.get("validThrough"), 40),
                "date_posted": clean(n.get("datePosted"), 40),
            }
    return None


def fetch_structured(url: str, timeout_budget: float, stats: dict | None = None) -> dict | None:
    """Fetch the source page once and read its JobPosting JSON-LD. A fetch
    failure answers None (the row keeps its feed text and fails the word
    floor honestly if it must). v6.82.1 — `stats["no_data"]` counts a page
    that was READ (HTTP 200) and carries no JobPosting data: it answers
    None like a refusal does (the row stays transient) but is no fetch
    failure."""
    if time.time() > timeout_budget:
        return None
    try:
        r = _get_with_ua_retry(url)
        if r.status_code != 200:
            return None
        body = r.text[:MAX_BODY_BYTES]
        found = structured_job(body)
        if found is None and stats is not None:
            stats["no_data"] = stats.get("no_data", 0) + 1
        return found
    except Exception:  # noqa: BLE001 — the page is best-effort enrichment
        return None


# ── Feed mappers ───────────────────────────────────────────────────────────

def source_rss_generic(url: str):
    """rss / gnews: generic RSS with the edge's geo-hint + slug-company
    + 'Company: Role' title-split fallbacks. Rows with no company at all
    go to the AI enrich lane (main handles raw_item rows). A 200 that
    carries HTML instead of XML (dreamjob.ma) names itself instead of
    silently yielding zero items."""
    text = fetch_text(url)
    items, channel_title = parse_rss_like(text)
    if not items and not channel_title:
        stripped = text.lstrip()[:15].lower()
        if stripped.startswith(("<!doctype", "<html")):
            print(f"    {_redact_urls(url)[:60]}: 200 but serves HTML, not a feed — "
                  f"the url is a page, not an RSS endpoint (fix it in the Data Sources panel)", file=sys.stderr)
            return
    geo_hint = geo_hint_from_channel(channel_title)
    for it in items[:MAX_PER_SOURCE]:
        title, link = clean(it["title"], 160), it["link"]
        if not (title and link):
            continue
        if redirect_hop(link):
            continue  # v6.77.0 — a redirect hop names no publisher
        meta = it["meta"]
        company = clean(meta.get("company"), 80) or slug_company(link)
        head, tail = ("", title)
        if not company:
            head, tail = split_title_company(title)
            company, title = head, tail
        # v6.77.0 — the SOURCE'S OWN text, whole: the machine-assembled
        # "Location: … · Type: …" prefix is dropped (that is what the AI
        # prompt used to re-assemble); the location/salary still ride their
        # own row fields. Paragraph breaks survive; the cap is the edge's.
        desc = html_to_text(it["description"])
        yield raw_item(title, company, link, meta.get("location") or geo_hint, desc,
                      meta.get("salary"), meta.get("categories", [])[:4],
                      " ".join(meta.get("categories", [])[:4]), it.get("date") or None)


def source_json_api(url: str):
    """json-api: the jobicy-style generic (feed.js v6 fix): jobs[] or a
    bare array, v1 (position/company/description) AND v2 (jobTitle/
    companyName/jobDescription) layouts, list-shaped jobIndustry AND
    jobType (the 2026-11-24 str+list crash), labeled geo/level/type
    bits, salary fields folded in."""
    data = fetch_json(url)
    jobs = data if isinstance(data, list) else (data.get("jobs") or [])
    for j in jobs[:MAX_PER_SOURCE]:
        if not isinstance(j, dict):
            continue
        title = j.get("jobTitle") or j.get("position") or j.get("title") or j.get("role")
        url_j = j.get("url") or j.get("link") or j.get("jobUrl") or j.get("absolute_url")
        if not (title and url_j):
            continue
        company = (j.get("companyName") or j.get("company")
                   or j.get("company_name") or j.get("organization") or slug_company(url_j))
        industry = j.get("jobIndustry") or j.get("industry")
        industry = " ".join(industry) if isinstance(industry, list) else (industry or "")
        jtype = j.get("jobType") or j.get("job_type") or j.get("type")
        jtype = " ".join(jtype) if isinstance(jtype, list) else (jtype or "")
        bits = [clean(x, 60) for x in (j.get("jobGeo"), j.get("candidate_required_location"),
                                       j.get("candidate_location"), j.get("location"),
                                       j.get("jobLevel"), jtype, industry,
                                       j.get("jobCategory") or j.get("category")) if x]
        salary = j.get("salary") or ""
        if not salary and (j.get("salaryMin") or j.get("salaryMax")):
            salary = f"{j.get('salaryCurrency') or 'USD'} {j.get('salaryMin') or '?'}-{j.get('salaryMax') or '?'}" \
                     + (f" / {j.get('salaryPeriod')}" if j.get("salaryPeriod") else "")
        # v6.77.0 — the source's own text, whole (no machine prefix, no
        # excerpt+description glue: the description IS the posting).
        desc = html_to_text(j.get("jobDescription") or j.get("description") or "")
        tags = j.get("tags") if isinstance(j.get("tags"), list) else []
        yield raw_item(title, company, url_j, j.get("jobGeo") or j.get("candidate_location") or j.get("location"),
                       desc, salary, tags[:8], " ".join(x for x in [industry, j.get("jobCategory") or ""] if x),
                       j.get("pubDate") or j.get("publication_date") or j.get("published_at") or j.get("updated_at"))


def source_remotive(url: str = "https://remotive.com/api/remote-jobs", limit: int = 50):
    data = fetch_json(url, {"limit": limit} if "remotive.com/api/remote-jobs" in url else None)
    for j in (data.get("jobs") or [])[:MAX_PER_SOURCE]:
        jt = re.sub(r"[_-]+", " ", str(j.get("job_type") or ""))
        bits = []
        if j.get("candidate_required_location"):
            bits.append("Location: " + clean(j["candidate_required_location"], 90))
        if jt:
            bits.append("Type: " + clean(jt, 30))
        if j.get("category"):
            bits.append("Category: " + clean(j["category"], 60))
        if j.get("salary"):
            bits.append("Salary: " + clean(j["salary"], 40))
        if isinstance(j.get("tags"), list) and j["tags"]:
            bits.append("Skills: " + clean(", ".join(j["tags"]), 220))
        desc = html_to_text(j.get("description") or "")
        yield raw_item(j.get("title"), j.get("company_name"), j.get("url"),
                       j.get("candidate_required_location"), desc, j.get("salary"),
                       (j.get("tags") or [])[:8], j.get("category"), j.get("publication_date"))


def source_greenhouse(board: str):
    """Greenhouse's jobs list carries no text; `?content=true` returns each
    posting's own full description. v6.77.0 — the descriptions are carried
    whole (html_to_text keeps the paragraphs); the feed's own content flag
    is the difference between a thin row and an admissible one."""
    data = fetch_json(f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs",
                      {"content": "true"})
    for j in (data.get("jobs") or [])[:MAX_PER_SOURCE]:
        yield raw_item(j.get("title"), j.get("company_name") or board, j.get("absolute_url"),
                       (j.get("location") or {}).get("name"),
                       html_to_text(j.get("content") or ""), "", [],
                       "software", j.get("first_published"))


def source_lever(company: str):
    """lever (v6.34.0): api.lever.co/v0/postings/{company}?mode=json — the
    edge's Lever adapter shape. v6.77.0 — descriptionPlain (the posting's
    own plain text) is carried whole; the lists/descriptions HTML field
    would duplicate it. An error dict (bad board, 429 JSON) must not crash
    the walk."""
    data = fetch_json(f"https://api.lever.co/v0/postings/{company}", {"mode": "json"})
    for j in (data if isinstance(data, list) else [])[:MAX_PER_SOURCE]:
        if not isinstance(j, dict):
            continue
        cats = j.get("categories") or {}
        yield raw_item(j.get("text"), company, j.get("hostedUrl"),
                       cats.get("location"), html_to_text(j.get("descriptionPlain") or ""),
                       "", [], cats.get("team"), j.get("createdAt"))


# QPS pacing for the discovery lanes (zai free tier: ONE concurrent
# request per key; parallel.ai similar). Shared across both lanes so a
# zai query followed instantly by a parallel query on the same provider
# family still honors the gap.
_DISCOVERY_LAST_CALL = 0.0
_DISCOVERY_MIN_GAP_S = 1.1


def _discovery_pace():
    global _DISCOVERY_LAST_CALL
    wait = _DISCOVERY_LAST_CALL + _DISCOVERY_MIN_GAP_S - time.time()
    if wait > 0:
        time.sleep(wait)
    _DISCOVERY_LAST_CALL = time.time()


def source_zai_websearch(feed: dict, pool: ProviderPool):
    """websearch: Z.AI web-search discovery on the dedicated Tool API —
    the SAME zai key chain as the site's source (feed.js v6.3/v6.19.8):
    key-slot rotation on 429/503/401/403, sticky slot, search-prime
    engine, count 20, recency filter. URL-shaped queries are FETCHED as
    feed endpoints instead of searched (the dashboard's whatjobs-style
    entries ride this).

    THE LIVE 2026-11-24 LESSON ('no zai key answered', zero items): the
    free tier allows ONE concurrent request per key and throttles QPS
    bursts — three queries back-to-back on one key is a guaranteed 429.
    The edge serializes through withZaiGate for exactly this reason; the
    port paces ≥1.1s between zai calls (shared with the parallel lane
    via _discovery_pace) and names WHY each key failed so the log
    separates a throttled key from a dead one.

    THE SECOND LIVE LESSON (v6.34.1 run, same day): both keys 429'd on
    the FIRST query despite pacing — these keys are SHARED with the
    site's edge, which enriches continuously between scraper runs. When
    the run lands mid-edge-burst every key is already hot, and pacing
    only spaces the scraper's own calls. The edge's withZaiGate answer
    is backoff-and-retry; the port now does the same: when every key
    answers 429/503, sleep (Retry-After or a growing backoff, capped at
    20s) and re-poll the chain — up to 2 extra rounds. 401/403 keys are
    dead and exempt from the retry; only throttled keys get re-tried."""
    chains = pool.chains.get("zai") or []
    queries = feed.get("queries") or ([feed["query"]] if feed.get("query") else [])
    recency = feed.get("recency") if feed.get("recency") in ("oneDay", "oneWeek", "oneMonth", "oneYear", "noLimit") else "oneWeek"
    for q in queries:
        if q.startswith("http"):
            yield from feed_endpoint_jobs(q)
            continue
        if not chains:
            print("    zai-websearch: no zai key in the pool (add one in AI Center)", file=sys.stderr)
            return
        _discovery_pace()
        data = None
        why = []
        throttled_rounds = 0
        while data is None:
            start = pool.pos.get("zai", 0) % len(chains)
            throttled = 0
            for ki in range(len(chains)):
                idx = (start + ki) % len(chains)
                key = chains[idx]
                # skip keys under cooldown from THIS run's earlier rounds —
                # but a skipped key still counts as throttled so the retry
                # round below keeps waiting for its cooldown to expire
                # (otherwise a full cooldown sweep breaks the loop early
                # and the lane gives up one round too soon)
                if pool.key_cooldown.get(("zai", idx), 0) > time.time():
                    why.append(f"key#{idx + 1}: cooldown")
                    throttled += 1
                    continue
                try:
                    resp = SESSION.post("https://api.z.ai/api/paas/v4/web_search",
                                        json={"search_engine": "search-prime", "search_query": q,
                                              "count": 20, "search_recency_filter": recency},
                                        headers={"authorization": f"Bearer {key}",
                                                 "content-type": "application/json",
                                                 "accept-language": "en-US,en"}, timeout=15)
                except requests.RequestException as exc:
                    print(f"    zai-websearch query failed: {exc}", file=sys.stderr)
                    return
                if resp.status_code == 200:
                    pool.pos["zai"] = idx
                    data = resp.json()
                    break
                if resp.status_code in (429, 503, 401, 403):
                    slot = pool._slot("zai", idx)  # noqa: SLF001 — same-module bookkeeping
                    reason = (resp.headers.get("Retry-After") and f"429 retry-after {resp.headers['Retry-After']}s") \
                        or f"http_{resp.status_code}"
                    why.append(f"key#{idx + 1}: {reason}")
                    if resp.status_code in (429, 503):
                        pool.stats["zai"]["rate_limited"] += 1
                        slot["rate_limited"] += 1
                        throttled += 1
                        until = pool._retry_after(resp)  # noqa: SLF001
                        if until:
                            pool.key_cooldown[("zai", idx)] = until
                    else:
                        pool.stats["zai"]["key_errors"] += 1
                        slot["dead"] = True
                    continue
                print(f"    zai-websearch: http_{resp.status_code} (endpoint problem — no key can fix it)", file=sys.stderr)
                return
            if data is not None:
                break
            if throttled and throttled_rounds < 2:
                # every reachable key answered 429/503 — the keys are
                # shared with the edge and already hot. Back off and
                # re-poll: honor the longest remaining key cooldown
                # (Retry-After), else 3s→6s, capped at 20s.
                throttled_rounds += 1
                delay = min(3.0 * throttled_rounds, 20.0)
                for (pid_cd, idx), until in list(pool.key_cooldown.items()):
                    if pid_cd == "zai" and until > time.time():
                        delay = max(delay, min(until - time.time(), 20.0))
                print(f"    zai-websearch: all keys throttled — backing off {delay:.0f}s "
                      f"(round {throttled_rounds}/2)", file=sys.stderr)
                time.sleep(delay)
                _discovery_pace()
                why.clear()
                continue
            break
        if not data:
            print(f"    zai-websearch: no zai key answered ({'; '.join(why) or 'unknown'}) — "
                  f"keys are throttled (QPS) or invalid; the AI Center slot report tells which", file=sys.stderr)
            return
        seen = set()
        for s in (data.get("search_result") or data.get("results") or [])[:MAX_PER_SOURCE]:
            url_s = s.get("link") or ""
            if not (url_s.startswith("http") and url_s not in seen):
                continue
            seen.add(url_s)
            bits = []
            if s.get("media"):
                bits.append("Source: " + clean(s["media"], 60))
            if s.get("publish_date"):
                bits.append("Published: " + clean(s["publish_date"], 30))
            desc = ("\n".join(bits) + ("\n" if bits else "") + clean(s.get("content"), 1000))[:1200]
            yield raw_item(s.get("title"), slug_company(url_s), url_s, "", desc,
                           "", [], "", None)


def source_parallel(feed: dict, pool: ProviderPool):
    """parallel: parallel.ai search discovery (feed.js v6.5/v6.19.8) —
    x-api-key chain rotation, mode 'fast', the feed's own objective.
    URL-shaped queries are FETCHED as feed endpoints instead (same rule
    as the websearch lane)."""
    chains = pool.chains.get("parallel") or []
    queries = feed.get("queries") or ([feed["query"]] if feed.get("query") else [])
    objective = clean(feed.get("objective"), 200) or "Find currently open job postings matching the search queries"
    for q in queries:
        if q.startswith("http"):
            yield from feed_endpoint_jobs(q)
            continue
        if not chains:
            print("    parallel: no parallel key in the pool (add one in AI Center)", file=sys.stderr)
            return
        _discovery_pace()
        start = pool.pos.get("parallel", 0) % len(chains)
        data = None
        why = []
        for ki in range(len(chains)):
            idx = (start + ki) % len(chains)
            key = chains[idx]
            try:
                resp = SESSION.post("https://api.parallel.ai/v1/search",
                                    json={"mode": "fast", "objective": objective, "search_queries": [q]},
                                    headers={"x-api-key": key, "content-type": "application/json"}, timeout=15)
            except requests.RequestException as exc:
                print(f"    parallel query failed: {exc}", file=sys.stderr)
                return
            if resp.status_code == 200:
                pool.pos["parallel"] = idx
                data = resp.json()
                break
            if resp.status_code in (429, 503, 401, 403):
                slot = pool._slot("parallel", idx)  # noqa: SLF001
                reason = (resp.headers.get("Retry-After") and f"429 retry-after {resp.headers['Retry-After']}s") \
                    or f"http_{resp.status_code}"
                why.append(f"key#{idx + 1}: {reason}")
                if resp.status_code in (429, 503):
                    pool.stats["parallel"]["rate_limited"] += 1
                    slot["rate_limited"] += 1
                    until = pool._retry_after(resp)  # noqa: SLF001
                    if until:
                        pool.key_cooldown[("parallel", idx)] = until
                else:
                    pool.stats["parallel"]["key_errors"] += 1
                    slot["dead"] = True
                continue
            print(f"    parallel: http_{resp.status_code} (endpoint problem — no key can fix it)", file=sys.stderr)
            return
        if not data:
            print(f"    parallel: no parallel key answered ({'; '.join(why) or 'unknown'}) — "
                  f"keys are throttled or invalid; the AI Center slot report tells which", file=sys.stderr)
            return
        seen = set()
        for s in (data.get("results") or [])[:MAX_PER_SOURCE]:
            url_s = s.get("url") or ""
            if not (url_s.startswith("http") and url_s not in seen):
                continue
            seen.add(url_s)
            bits = []
            if s.get("publish_date"):
                bits.append("Published: " + clean(s["publish_date"], 30))
            excerpts = s.get("excerpts") if isinstance(s.get("excerpts"), list) else []
            desc = ("\n".join(bits) + ("\n" if bits else "")
                    + clean(" ".join(excerpts), 1000))[:1200]
            yield raw_item(s.get("title"), slug_company(url_s), url_s, "", desc,
                           "", [], "", None)


def feed_endpoint_jobs(url: str):
    """A URL-shaped 'query' (the dashboard's whatjobs entry) is a feed
    ENDPOINT, not a search string: fetch it and map RSS/Atom/generic-XML
    or JSON with the generic mappers."""
    try:
        text = fetch_text(url)
    except Exception as exc:  # noqa: BLE001 — one dead endpoint never kills the run
        # v6.64.15 (external-audit finding 3): the endpoint URL and the raw
        # exception string can both carry the feed's query string — signed
        # feeds put tokens there (?api_key=…, X-Amz-Signature=…). Both are
        # redacted before they reach the (PUBLIC) Actions logs: every
        # http(s) token is cut at its first ? or #.
        print(f"    endpoint query failed ({_redact_urls(url)[:60]}): {_redact_urls(exc)}", file=sys.stderr)
        return
    stripped = text.lstrip()[:1]
    if stripped == "<":
        items, _channel = parse_rss_like(text)
        if items:
            for it in items[:MAX_PER_SOURCE]:
                title, link = clean(it["title"], 160), it["link"]
                if not (title and link):
                    continue
                if redirect_hop(link):
                    continue  # v6.77.0 — a redirect hop names no publisher
                meta = it["meta"]
                company = clean(meta.get("company"), 80) or slug_company(link)
                head, tail = ("", title)
                if not company:
                    head, tail = split_title_company(title)
                    company, title = head, tail
                desc = html_to_text(it["description"])
                yield raw_item(title, company, link, meta.get("location"), desc,
                               meta.get("salary"), meta.get("categories", [])[:4], "",
                               it.get("date") or None)
            return
        # generic <job>-shaped XML (whatjobs-style APIs): not RSS — walk
        # every element whose local name looks like a posting record.
        yield from _generic_xml_jobs(text)
        return
    try:
        data = json.loads(text)
    except Exception:  # noqa: BLE001
        print(f"    endpoint query: unparseable content from {_redact_urls(url)[:60]}", file=sys.stderr)
        return
    if isinstance(data, dict):
        data = data.get("jobs") or data.get("results") or []
    if isinstance(data, list):
        for j in data[:MAX_PER_SOURCE]:
            if isinstance(j, dict):
                yield raw_item(j.get("title") or j.get("jobTitle") or j.get("position"),
                               j.get("company") or j.get("company_name") or j.get("companyName"),
                               j.get("url") or j.get("link"),
                               j.get("location") or j.get("city") or j.get("jobGeo"),
                               clean(j.get("description") or j.get("jobDescription"), 1600),
                               j.get("salary"), [], j.get("category") or "",
                               j.get("pubDate") or j.get("publication_date"))


def _generic_xml_jobs(text: str):
    try:
        root = ET.fromstring(text.encode("utf-8"))
    except ET.ParseError:
        return
    record_tags = {"job", "position", "vacancy", "posting", "ad"}
    fields = {"title": ("title", "jobtitle", "job_title", "position"),
              "company": ("company", "companyname", "company_name", "organization", "employer"),
              "url": ("url", "link", "joburl", "apply_url"),
              "location": ("location", "city", "jobgeo", "candidate_location"),
              "salary": ("salary", "salaryrange", "pay"),
              "description": ("description", "jobdescription", "summary", "content"),
              "date": ("pubdate", "published", "published_date", "publication_date", "created")}
    for el in root.iter():
        if _local(el.tag) not in record_tags:
            continue
        row = {}
        for child in el:
            name = _local(child.tag)
            for field, names in fields.items():
                if name in names and field not in row and (child.text or "").strip():
                    row[field] = html.unescape(child.text.strip())
        if row.get("title") and row.get("url"):
            company = row.get("company") or slug_company(row["url"])
            head, tail = ("", row["title"])
            if not company:
                head, tail = split_title_company(row["title"])
                company = head
            yield raw_item(tail, company, row["url"], row.get("location"),
                           clean(row.get("description"), 1600), row.get("salary"),
                           [], "", row.get("date"))


# Legacy dedicated mappers (pre-config sources.json entries) — kept for
# backward compatibility; the dashboard drives the generic types above.

def source_jobicy(count: int = 50):
    yield from source_json_api(f"https://jobicy.com/api/v2/remote-jobs?count={count}")


def source_remoteok():
    data = fetch_json("https://remoteok.com/api")
    for j in (data[1:] if isinstance(data, list) else [])[:MAX_PER_SOURCE]:
        if not isinstance(j, dict):
            continue
        salary = f"${j.get('salary_min')}-${j.get('salary_max')}" if j.get("salary_min") and j.get("salary_max") else ""
        yield raw_item(j.get("position"), j.get("company"), j.get("url"), j.get("location"),
                       html_to_text(j.get("description") or ""), salary, (j.get("tags") or [])[:8],
                       " ".join((j.get("tags") or [])[:5]), j.get("date") or j.get("epoch"))


def source_himalayas():
    yield from source_rss_generic("https://himalayas.app/jobs/rss")


def source_wwr():
    yield from source_rss_generic("https://weworkremotely.com/categories/remote-programming-jobs.rss")


LEGACY_SOURCES = {
    "jobicy": lambda feed: source_jobicy(),
    "remoteok": lambda feed: source_remoteok(),
    "himalayas": lambda feed: source_himalayas(),
    "wwr": lambda feed: source_wwr(),
}


def feed_to_jobs(feed: dict, pool: ProviderPool):
    """Dispatch one dashboard feed entry by its type — the same type
    vocabulary the Data Sources panel saves."""
    typ = feed.get("type") or ""
    fid = feed.get("id") or typ
    if typ in ("rss", "gnews"):
        if not feed.get("url"):
            raise ValueError("rss/gnews source needs a url")
        yield from source_rss_generic(feed["url"])
    elif typ == "json-api":
        if not feed.get("url"):
            raise ValueError("json-api source needs a url")
        yield from source_json_api(feed["url"])
    elif typ == "remotive":
        yield from source_remotive(feed.get("url") or "https://remotive.com/api/remote-jobs")
    elif typ == "greenhouse":
        yield from source_greenhouse(feed.get("board") or fid)
    elif typ == "lever":
        yield from source_lever(feed.get("company") or fid)
    elif typ == "websearch":
        yield from source_zai_websearch(feed, pool)
    elif typ == "parallel":
        yield from source_parallel(feed, pool)
    elif typ in LEGACY_SOURCES:
        yield from LEGACY_SOURCES[typ](feed)
    else:
        raise ValueError(f"unsupported feed type: {typ}")


# ── The config channel + the offline fallback ──────────────────────────────

def fetch_config() -> dict | None:
    """GET {SITE_URL}/api/ingest?config=1 — the dashboard's feeds list
    (state_rows 'feeds') + the AI Center's key pool (ai_keys), exactly
    what the site's own pipeline uses. None on any failure (offline
    sources.json fallback)."""
    try:
        resp = SESSION.get(f"{SITE_URL}/api/ingest", params={"config": "1"},
                           headers={"Authorization": f"Bearer {INGEST_SECRET}"}, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            if data.get("success") and isinstance(data.get("feeds"), list):
                return data
        print(f"config channel: HTTP {resp.status_code} — falling back to sources.json", file=sys.stderr)
    except Exception as exc:  # noqa: BLE001 — the fallback must always engage
        print(f"config channel unreachable ({exc}) — falling back to sources.json", file=sys.stderr)
    return None


def load_feeds(cfg: dict | None) -> list[dict]:
    if cfg:
        feeds = [f for f in cfg["feeds"] if isinstance(f, dict) and f.get("enabled", True)]
        print(f"config: {len(feeds)} enabled feeds from the dashboard ({cfg.get('feeds_source')})")
    else:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "sources.json"), encoding="utf-8") as fh:
            feeds = [f for f in json.load(fh).get("sources", []) if f.get("enabled", True)]
        print(f"config: offline — {len(feeds)} enabled feeds from sources.json")
    # RANDOM scrape order (the owner's design): consecutive runs must not
    # hammer the sources in the same sequence. SCRAPER_SEED pins it for
    # reproducible test runs.
    # v6.35.0 — a non-integer SCRAPER_SEED repo variable used to crash
    # load_feeds with a raw traceback before any scraping; fall back to
    # the unseeded shuffle.
    try:
        random.Random(int(os.environ["SCRAPER_SEED"])).shuffle(feeds)
    except (KeyError, ValueError):
        random.shuffle(feeds)
    return feeds


def enrich_row(raw: dict, pool: ProviderPool, deadline: float) -> dict | None:
    """The messy-source lane (what the website does with its AI pool):
    extract title/company/location/salary/category/tags from raw posting
    text. v6.77.0 — the description is NO LONGER the model's to write: the
    row keeps its own raw text (carried whole by map_job), and the prompt
    extracts the structured fields only. Rows without this stay dropped —
    the site's own pipeline has the same company-required contract."""
    pool.enrich["calls"] += 1
    if time.time() > deadline:
        return None
    body = "\n".join(x for x in [f"Title: {raw['title']}" if raw["title"] else "",
                                 f"Location: {raw['location']}" if raw["location"] else "",
                                 clean(raw["description"], 1200)] if x)
    text = pool.chat(EXTRACT_SYSTEM,
                     EXTRACT_USER.format(categories=", ".join(CATEGORIES), raw=body),
                     want_json=True, deadline=deadline)
    if not text:
        return None
    data = extract_json(text)
    if not data:
        return None
    job = map_job(data.get("title") or raw["title"], data.get("company"), raw["url"],
                  data.get("location") or raw["location"],
                  raw["description"],
                  data.get("salary") or raw["salary"],
                  data.get("tags") if isinstance(data.get("tags"), list) else raw["tags"],
                  data.get("category") or raw["category_hint"], None)
    if job and data.get("category") in CATEGORIES:
        job["category"] = data["category"]
    if job:
        pool.enrich["ok"] += 1
    return job


def post_pool_report(report: dict, rejected: list[str] | None = None) -> None:
    """Run-end telemetry: the per-provider/per-slot verdicts land in
    ai_pool_state.scraper_pool on the edge (the admin AI-status panel
    renders them). v6.77.0 — `rejected` carries the urls the run itself
    refused (an AI 'reject' verdict, or a posting that stayed too short
    after the source page was read): the edge hashes them into its
    rejection memory so the next run skips them before spending a page
    fetch or a review. Best-effort — never fails the run."""
    payload = {"pool_report": report}
    if rejected:
        payload["rejected"] = rejected[:500]
    try:
        resp = SESSION.post(f"{SITE_URL}/api/ingest",
                            headers={"Authorization": f"Bearer {INGEST_SECRET}"},
                            json=payload, timeout=30)
        merged = ""
        try:
            merged = f", {resp.json().get('merged')} providers merged"
            if rejected:
                merged += f", {resp.json().get('rejected_remembered') or 0} rejected remembered"
        except Exception:  # noqa: BLE001
            pass
        print(f"pool report: HTTP {resp.status_code}{merged}")
    except Exception as exc:  # noqa: BLE001
        print(f"pool report failed (non-fatal): {exc}", file=sys.stderr)


def fetch_command() -> dict | None:
    """v6.82.0 — GET {SITE_URL}/api/ingest?command=1: the light poll a
    marathon run uses between passes (the run request or a stop flag,
    without the known-url set). None on any failure — a poll that cannot
    reach the site never stops a run."""
    try:
        resp = SESSION.get(f"{SITE_URL}/api/ingest", params={"command": "1"},
                           headers={"Authorization": f"Bearer {INGEST_SECRET}"}, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            cmd = data.get("command") if isinstance(data, dict) else None
            return cmd if isinstance(cmd, dict) else None
    except Exception as exc:  # noqa: BLE001 — the type name only: no URL in the log
        print(f"command poll failed (non-fatal): {type(exc).__name__}", file=sys.stderr)
    return None


def post_run_report(report: dict) -> dict | None:
    """v6.82.0 — POST {SITE_URL}/api/ingest {"scraper_report": …}: the run's
    progress card (the AI Center renders it live — a marathon reports once
    per pass). The answer carries the current command, so a stop flag is
    seen without an extra poll. Best-effort: a report that cannot reach the
    site never fails the run. Returns the answer body or None."""
    try:
        resp = SESSION.post(f"{SITE_URL}/api/ingest",
                            headers={"Authorization": f"Bearer {INGEST_SECRET}"},
                            json={"scraper_report": report}, timeout=30)
        print(f"run report: HTTP {resp.status_code} (pass {report.get('pass')}, {report.get('state')})")
        if resp.status_code == 200:
            body = resp.json()
            if isinstance(body, dict):
                return body
    except Exception as exc:  # noqa: BLE001 — the type name only: no URL in the log
        print(f"run report failed (non-fatal): {type(exc).__name__}", file=sys.stderr)
    return None


def fair_share_deal(queue: list[dict]) -> list[dict]:
    """TRUE round-robin interleave of the enrich queue per source lane:
    row 0 of every lane, then row 1 of every lane, … (zip_longest) — NOT
    per-lane concatenation, which would just re-create the FIFO
    starvation. Strips the _src lane tag so it never reaches the ingest
    payload. THE v6.34.1 LESSON: FIFO let gnews-linkedin's 60 rows eat
    the whole ENRICH_LIMIT while smaller lanes never saw AI budget."""
    lanes = collections.OrderedDict()
    for raw in queue:
        lanes.setdefault(raw.get("_src") or "?", []).append(raw)
    dealt = [row for tup in itertools.zip_longest(*lanes.values())
             for row in tup if row is not None]
    for raw in dealt:
        raw.pop("_src", None)
    return dealt


def run_pass(feeds: list[dict], pool: ProviderPool, known_urls: set[str], rejected_hashes: set[str],
             skip: set[str], limits: dict) -> dict:
    """v6.82.0 — ONE full pipeline pass: feeds → enrich → source-page fetch →
    AI review → the listing standard → ship. Returns the pass tallies, grows
    `known_urls` by every url the site took (a later pass never re-reviews
    them) and `rejected_hashes` by every stable refusal. Rows that failed
    TRANSIENTLY (no AI answer, a page-fetch failure) come back in
    `transient`; rows the page-fetch cap never reached come back in
    `capped` — the marathon retries both next pass and gives up on a url
    after STUCK_AFTER_STREAK failed attempts. `limits` carries the per-pass
    knobs (enrich_limit, review_limit, page_fetch_limit,
    page_fetch_budget_s, ai_budget_s); a normal run passes the module
    defaults and is byte-for-byte the pre-v6.82.0 single pass."""
    def url_hash(url: str) -> str:
        import hashlib
        return hashlib.sha256((url or "").strip().encode("utf-8")).hexdigest()[:16]

    seen_urls: set[str] = set()
    all_jobs: list[dict] = []
    enrich_queue: list[dict] = []
    failures: list[str] = []
    hop_dropped = mem_skipped = stuck_skipped = 0

    for feed in feeds:
        sid = feed.get("id") or feed.get("type")
        got = enqueued = 0
        try:
            for raw in feed_to_jobs(feed, pool):
                if not raw["url"] or raw["url"] in seen_urls:
                    continue
                if redirect_hop(raw["url"]):
                    hop_dropped += 1  # v6.77.0 — a redirect hop ships nothing
                    seen_urls.add(raw["url"])
                    continue
                if url_hash(raw["url"]) in rejected_hashes:
                    mem_skipped += 1
                    seen_urls.add(raw["url"])
                    continue
                if raw["url"] in skip:
                    stuck_skipped += 1  # v6.82.0 — failed transiently on too many passes
                    seen_urls.add(raw["url"])
                    continue
                if raw["company"]:
                    job = map_job(raw["title"], raw["company"], raw["url"], raw["location"],
                                  raw["description"], raw["salary"], raw["tags"],
                                  raw["category_hint"], raw["date"])
                    if job:
                        seen_urls.add(raw["url"])
                        all_jobs.append(job)
                        got += 1
                else:
                    # messy source row (search discovery, aggregators) —
                    # the AI enrich lane is its only path to a company.
                    seen_urls.add(raw["url"])
                    raw["_src"] = sid  # fair-share lane tag (see below)
                    enrich_queue.append(raw)
                    enqueued += 1
        except Exception as exc:  # noqa: BLE001 — one dead feed never kills the run
            # v6.53.0 (X2): the exception text can carry the full request URL
            # (signed feeds put credentials in the query string) — cut it.
            safe_exc = _redact_urls(exc)
            failures.append(f"{sid}: {safe_exc}")
            print(f"  source {sid} FAILED: {safe_exc}", file=sys.stderr)
        print(f"{sid}: {got} jobs" + (f", {enqueued} queued for AI enrich" if enqueued else ""))

    # ── AI phase (bounded by ENRICH_LIMIT/REVIEW_LIMIT + wall clock) ──────
    # THE LIVE 2026-11-24 LESSON: one bad row in this loop killed the whole
    # run (KeyError on the prompt template) AFTER the feeds were already
    # scraped — every per-row AI op is now individually guarded so a bug
    # costs ONE row, never the batch ship.
    #
    # THE SAME-RUN FAIR-SHARE LESSON (v6.34.1, 40/40 enriched, 100 dropped):
    # a FIFO queue lets the biggest single source (gnews-linkedin's 60 rows)
    # eat the whole ENRICH_LIMIT every run while smaller lanes (feed-17,
    # parallel-websearch) NEVER get AI budget. The queue is now dealt
    # round-robin per source: every lane advances together, and the biggest
    # source only takes its leftover share at the end.
    transient: set[str] = set()
    if enrich_queue:
        enrich_queue[:] = fair_share_deal(enrich_queue)
        # v6.35.1 — external-audit "dedup after AI" finding: already-stored
        # rows leave the AI queue (they were enriched when first stored;
        # re-enriching every run is a pure credit burn at 48 runs/day).
        if known_urls:
            before = len(enrich_queue)
            enrich_queue[:] = [r for r in enrich_queue if r["url"] not in known_urls]
            if before != len(enrich_queue):
                print(f"enrich: {before - len(enrich_queue)} row(s) skipped — already stored (known_urls)")
    new_candidates = sum(1 for j in all_jobs if j["url"] not in known_urls) + len(enrich_queue)
    deadline = time.time() + limits.get("ai_budget_s", AI_BUDGET_S)
    # v6.82.1 — the enrich lane's own wall: never more than its share, so
    # the review lane keeps AI_BUDGET_S - ENRICH_BUDGET_S of the pass.
    enrich_deadline = min(deadline, time.time() + limits.get("enrich_budget_s", ENRICH_BUDGET_S))
    enriched = 0
    enrich_errors = 0
    for raw in enrich_queue[:limits.get("enrich_limit", ENRICH_LIMIT)]:
        try:
            job = enrich_row(raw, pool, enrich_deadline)
        except Exception as exc:  # noqa: BLE001 — one bad row never kills the ship
            enrich_errors += 1
            print(f"    enrich failed ({raw['url'][:60]}): {exc}", file=sys.stderr)
            continue
        if job:
            all_jobs.append(job)
            enriched += 1
        else:
            transient.add(raw["url"])  # v6.82.0 — no AI answer this pass; it returns next pass
    if enrich_queue:
        skipped = max(0, len(enrich_queue) - enriched)
        print(f"enrich: {enriched}/{min(len(enrich_queue), limits.get('enrich_limit', ENRICH_LIMIT))} rows extracted, "
              f"{skipped} dropped" + (f", {enrich_errors} errors" if enrich_errors else "")
              + (f" — the enrich wall ({int(limits.get('enrich_budget_s', ENRICH_BUDGET_S))}s) is spent, "
                 f"the rest return next pass" if time.time() > enrich_deadline and skipped else ""))

    # ── v6.77.0 — THE LISTING STANDARD, scraper side ──────────────────────
    # Stage A: the source-page fetch lane. A row whose own text cannot
    # describe the role (the RSS teasers, the thin feeds) gets its source
    # page fetched ONCE and its own JobPosting JSON-LD read. The row keeps
    # its feed text when the page answers nothing (a fetch failure is never
    # a refusal — see stage C). `_page_read` marks a row whose page was
    # actually fetched AND answered: only such a row's too-short refusal is
    # stable; a fetch failure returns next run.
    fetched_ok = fetched_fail = fetched_none = fetched_skip = fetched_nodata = 0
    page_stats = {"no_data": 0}  # v6.82.1 — a page that was READ and carries no JobPosting data
    thin = [j for j in all_jobs if word_count(j["description"]) < STANDARD_MIN_WORDS
            and j["url"] not in known_urls]
    fetch_budget = time.time() + limits.get("page_fetch_budget_s", PAGE_FETCH_BUDGET_S)
    fetch_cap = limits.get("page_fetch_limit", PAGE_FETCH_LIMIT)
    fetched = 0
    for job in thin[:fetch_cap]:
        # v6.82.1 — a row the lane's wall never reached is counted as such
        # (the first live v6.82.0 run printed "30 fetch failure(s)" for a
        # mix of slow pages, refusals and rows never attempted).
        if time.time() > fetch_budget:
            fetched_skip += 1
            continue
        before = page_stats["no_data"]
        structured = fetch_structured(job["url"], fetch_budget, page_stats)
        fetched += 1
        if structured is None:
            if page_stats["no_data"] > before:
                fetched_nodata += 1  # the page was read; it carries no JobPosting data
            else:
                fetched_fail += 1
            continue
        job["_page_read"] = True  # the page answered; its text is what it is
        text = structured.get("description") or ""
        if word_count(text) >= STANDARD_MIN_WORDS:
            job["description"] = text
            fetched_ok += 1
            # the page's own country fills a row that lacks one
            if structured.get("country") and job["location"] == "Worldwide":
                job["location"] = structured["country"]
                job["country_code"] = country_from_location(structured["country"])
        else:
            fetched_none += 1  # the page was read; its own text is too short
    if fetched or fetched_skip:
        print(f"page fetch: {fetched_ok} row(s) gained their posting's full text, "
              f"{fetched_fail} fetch failure(s), {fetched_nodata} without JobPosting data, "
              f"{fetched_none} too short, {fetched_skip} not reached (the lane's wall)")
    capped = {j["url"] for j in thin[fetch_cap:]}  # v6.82.0 — never reached this pass

    # Stage B: the AI review. Every genuinely NEW candidate is read by the
    # pool in batches; an 'ok' verdict lifts the word floor from 200 to 120
    # for a row whose link no employer controls. Missing ids are unreviewed
    # (the row waits for the next run). Known urls are not reviewed — the
    # site already has them.
    review_pool = [j for j in all_jobs if j["url"] not in known_urls]
    # v6.79.1 — the cap counts CALLS, not ok-verdicts: REVIEW_LIMIT is
    # documented as "max AI review CALLS" and one call reads REVIEW_BATCH
    # candidates. Counting verdicts stopped the first live run after 45
    # 'ok's (~3 calls' worth) and left 235 of 280 candidates unreviewed —
    # rows that then shipped only through the employer_controlled parity
    # hole and were refused by the edge as not_reviewed.
    # v6.82.0 — the cap is per pass: the module default for a normal run,
    # effectively unlimited for a backfill marathon (the pass AI budget
    # and the run wall are the marathon's bounds).
    review_cap = limits.get("review_limit", REVIEW_LIMIT)
    review_calls = 0
    reviewed_pass = 0
    # v6.82.1 — the review lane's own floor. When the pass budget is
    # already spent here (the enrich lane, a slow feed read), the lane
    # still gets REVIEW_MIN_BUDGET_S of its own and says so; the floor
    # never shortens a budget that still has more left.
    review_floor = limits.get("review_min_budget_s", REVIEW_MIN_BUDGET_S)
    review_starved = time.time() > deadline
    review_deadline = max(deadline, time.time() + review_floor)
    if review_pool and review_starved:
        print(f"review: the pass AI budget was spent before the review lane started — "
              f"it runs on its own {int(review_floor)}s floor")
    for i in range(0, len(review_pool), REVIEW_BATCH):
        batch = review_pool[i:i + REVIEW_BATCH]
        if review_calls >= review_cap:
            break
        for k, j in enumerate(batch):
            j["_id"] = str(i + k)
        try:
            verdicts = _review_candidates(batch, pool, review_deadline)
        except Exception as exc:  # noqa: BLE001 — one bad review never kills the ship
            print(f"    review failed ({exc})", file=sys.stderr)
            continue
        review_calls += 1
        for j in batch:
            v = verdicts.get(j["_id"])
            if v is None:
                pool.review["unreviewed"] += 1
                continue
            # `by` names the provider that actually read the batch — the
            # edge's normalizeReview refuses any other author.
            j["review"] = {"v": 1, "verdict": v["verdict"], "kind": v["kind"], "by": v["by"]}
            reviewed_pass += 1
            if v["verdict"] == "ok":
                pool.review["ok"] += 1
            else:
                pool.review["reject"] += 1
    if review_pool:
        print(f"review: {pool.review['ok']} ok, {pool.review['reject']} rejected, "
              f"{pool.review['unreviewed']} unreviewed "
              f"(of {len(review_pool)} new candidate(s))")

    # Stage C: the deterministic rules — words, language, link class.
    # A refused row ships nothing. `refused_permanent` rows are stable
    # refusals (an AI reject verdict, or too-short text AFTER a successful
    # page fetch) — they enter the rejection memory. `refused_transient`
    # rows (a fetch failure, the fetch lane's cap, an unreviewed row)
    # return next run.
    ship: list[dict] = []
    refused_permanent: list[str] = []
    refused_transient = 0
    by_reason: dict[str, int] = {}
    known_shipped = 0
    for j in all_jobs:
        if j["url"] in known_urls:
            # v6.79.1 — known urls ship NOTHING: the edge's UNIQUE
            # contract would only answer 'duplicate', and since v6.77.0
            # it re-judges every shipped row against the listing
            # standard — a stored row whose text is the old 600-char cut
            # now FAILS that gate, so re-shipping it risks the whole
            # batch 400ing ('no admissible jobs in batch', the exit-3
            # run of 11 December 2026). The row is already on the board;
            # dropping it from the ship costs nothing and saves the
            # 20/min ingest budget for new rows.
            known_shipped += 1
            continue
        review = j.get("review") or {}
        ok_verdict = review.get("verdict") == "ok"
        reject_verdict = review.get("verdict") == "reject"
        words = word_count(j["description"])
        floor = STANDARD_MIN_WORDS if ok_verdict else STANDARD_MIN_WORDS_UNREVIEWED
        reasons = []
        if reject_verdict:
            reasons.append("ai_rejected:" + review.get("kind", "other"))
        if words < floor:
            reasons.append("description_too_short" + ("" if ok_verdict else "_unreviewed"))
        if not looks_english(j["description"]):
            reasons.append("not_english")
        if not employer_controlled(j["url"]) and not ok_verdict:
            reasons.append("not_reviewed")
        if reasons:
            for r in reasons:
                by_reason[r] = by_reason.get(r, 0) + 1
            # a stable refusal: an AI reject, or too short with the source
            # page read (its own text is what it is). A fetch failure or
            # cap skip is transient — the next run re-reads the row.
            stable = reject_verdict or (words < floor and j.get("_page_read"))
            if stable:
                refused_permanent.append(j["url"])
            else:
                refused_transient += 1
                if j["url"] not in capped:
                    transient.add(j["url"])  # v6.82.0 — attempted and unresolved this pass
            continue
        ship.append(j)

    # the review verdict rides only the rows that carry one
    for j in ship:
        j.pop("_id", None)
        j.pop("_page_read", None)

    print(f"\ntotal: {len(all_jobs)} unique jobs, {len(ship)} admissible, "
          f"{len(refused_permanent) + refused_transient} below standard "
          + (f"({', '.join(f'{k}×{v}' for k, v in sorted(by_reason.items()))})" if by_reason else "")
          + f", {hop_dropped} redirect-hop link(s) dropped"
          + (f", {mem_skipped} rejection-memory skip(s)" if mem_skipped else "")
          + (f", {stuck_skipped} stuck-row skip(s)" if stuck_skipped else "")
          + (f", {known_shipped} already stored (not shipped)" if known_shipped else "")
          + f", {len(failures)} failed sources")

    stored = duplicates = rejected = 0
    ship_error = 0
    if DRY_RUN or not ship:
        return {"new_candidates": new_candidates, "reviewed": reviewed_pass, "shipped": 0, "duplicates": 0,
                "rejected": 0, "refused": len(refused_permanent) + refused_transient,
                "refused_permanent": refused_permanent, "pending": len(transient) + len(capped),
                "transient": transient, "capped": capped, "ship_error": 0, "failures": failures,
                "enrich_errors": enrich_errors, "review_starved": review_starved,
                "page_fetch": {"ok": fetched_ok, "fail": fetched_fail, "no_data": fetched_nodata,
                               "too_short": fetched_none, "not_reached": fetched_skip}}
    for i in range(0, len(ship), MAX_BATCH):
        batch = ship[i:i + MAX_BATCH]
        resp = None
        out = {}
        # v6.35.0 — audit M27: a 429 (the edge enforces 20/min; the old
        # fixed sleep(2) admitted ~30/min) DROPPED the batch for the run —
        # up to 50 jobs lost per hit. Retry with backoff instead; the lane
        # is idempotent (url dedupe + the API-side UNIQUE contract), so a
        # re-sent batch is always safe. Non-dict JSON bodies no longer
        # crash the loop either.
        for attempt in range(3):
            try:
                resp = SESSION.post(f"{SITE_URL}/api/ingest",
                                    headers={"Authorization": f"Bearer {INGEST_SECRET}"},
                                    json={"jobs": batch}, timeout=60)
                try:
                    body = resp.json()
                    out = body if isinstance(body, dict) else {}
                except Exception:  # noqa: BLE001
                    out = {}
                if resp.status_code == 429 and attempt < 2:
                    wait = 3.5 * (attempt + 1)
                    print(f"batch {i // MAX_BATCH + 1}: 429 — backing off {wait:.0f}s (attempt {attempt + 1}/3)", file=sys.stderr)
                    time.sleep(wait)
                    continue
                break
            except Exception as exc:  # noqa: BLE001
                print(f"batch {i // MAX_BATCH + 1}: transport failure ({type(exc).__name__}) — attempt {attempt + 1}/3", file=sys.stderr)
                if attempt < 2:
                    time.sleep(3.5 * (attempt + 1))
                    continue
                ship_error = 3
        if ship_error:
            break
        if resp is None:
            ship_error = 3
            break
        if resp.status_code == 200 and out.get("success"):
            # v6.35.4 — cross-repo contract fix (the site's newCount rule,
            # cron.js handleIngest): in supabase mode `inserted` is the
            # D1-mirrored SUBSET of `sb_inserted` (sbRouteJobInserts), so
            # the old sum double-counted every inline-mirrored row — masked
            # in production only while D1 writes were quota-parked. The
            # sb_inserted count is the new-row total whenever non-zero;
            # d1 / d1_fallback modes carry inserted only.
            n = (out.get("sb_inserted") or 0) or (out.get("inserted") or 0)
            stored += n
            duplicates += out.get("duplicates") or 0
            rejected += out.get("rejected") or 0
            # v6.82.0 — the site took (or already held) these rows: a later
            # pass of the same run must not review them again.
            known_urls.update(j["url"] for j in batch)
            print(f"batch {i // MAX_BATCH + 1}/{(len(ship) + MAX_BATCH - 1) // MAX_BATCH}: "
                  f"+{n} stored, {out.get('duplicates') or 0} dup, {out.get('rejected') or 0} rejected"
                  + (f" [{out.get('error')}]" if out.get("error") else ""))
        else:
            print(f"batch {i // MAX_BATCH + 1}: HTTP {resp.status_code} {out.get('error')}", file=sys.stderr)
            if resp.status_code == 403:
                ship_error = 4  # secret mismatch — fail loud, never silently
            elif resp.status_code == 200:
                # v6.35.1 — external-audit finding: a 200 whose body says
                # success:false used to fall through (200 was in the
                # tolerated set) — a rejected batch, silently skipped.
                # The edge answers 200 only on success shapes today, but
                # fail-loud beats a silent drop if that ever changes.
                ship_error = 3
            elif resp.status_code == 429:
                # v6.37.3 — external-audit finding (verified): a final 429
                # after the 3-attempt backoff sat in the tolerated set —
                # the batch (up to 50 jobs) was silently dropped while the
                # workflow stayed green. Fail loud instead: the lane is
                # idempotent, so the next scheduled run re-scans the same
                # feeds; a red run here surfaces real loss, not noise.
                print(f"batch {i // MAX_BATCH + 1}: 429 after 3 attempts — batch dropped; "
                      "failing the run (the next run re-scans the same feeds)", file=sys.stderr)
                ship_error = 5
            elif resp.status_code != 409:
                ship_error = 3
        if ship_error:
            break
        time.sleep(3.2)  # v6.35.0 — ≥ the edge's 20/min ingest limiter (2s admitted 30/min and tail batches 429'd)

    return {"new_candidates": new_candidates, "reviewed": reviewed_pass, "shipped": stored,
            "duplicates": duplicates, "rejected": rejected,
            "refused": len(refused_permanent) + refused_transient,
            "refused_permanent": refused_permanent, "pending": len(transient) + len(capped),
            "transient": transient, "capped": capped, "ship_error": ship_error,
            "failures": failures, "enrich_errors": enrich_errors, "review_starved": review_starved,
            "page_fetch": {"ok": fetched_ok, "fail": fetched_fail, "no_data": fetched_nodata,
                           "too_short": fetched_none, "not_reached": fetched_skip}}


def main() -> int:
    if not INGEST_SECRET:
        print("FATAL: INGEST_SECRET is not set (GitHub repo secret)", file=sys.stderr)
        return 1
    cfg = fetch_config()
    feeds = load_feeds(cfg)
    # v6.35.1 — the config channel ships the site's recent stored urls so
    # AI is spent only on genuinely new rows (see the enrich/review gates).
    known_urls: set[str] = set((cfg or {}).get("known_urls") or [])
    # v6.77.0 — the REJECTION MEMORY: urls the site (or a previous run)
    # refused, as 16-hex sha256 prefixes. A candidate whose hash matches is
    # skipped BEFORE a page fetch or a review is spent on it.
    rejected_hashes: set[str] = set((cfg or {}).get("rejected_urls") or [])
    pool = ProviderPool((cfg or {}).get("pool"))
    if cfg and cfg.get("pool"):
        print("pool: " + ", ".join(f"{p}×{len(ks)}" for p, ks in sorted(cfg["pool"].items())))
    else:
        print("pool: no provider keys configured — AI lanes idle (structured feeds unaffected)")
    if rejected_hashes:
        print(f"rejection memory: {len(rejected_hashes)} refused url hash(es) from the site")
    if DRY_RUN:
        print("DRY RUN: fetch + review + measure only — nothing ships")

    # v6.82.0 — THE RUN COMMAND. The AI Center's request rides the config
    # channel as `command` ({id, mode}); a run reports under its id, which
    # is how the site matches the run to the request. SCRAPER_MODE=backfill
    # (a workflow_dispatch input) starts the marathon without a request.
    command = (cfg or {}).get("command")
    if not isinstance(command, dict):
        command = None
    if command and command.get("stop"):
        command = None  # a stop for a run that never started: nothing to do
    marathon = bool(command and command.get("mode") == "backfill") \
        or os.environ.get("SCRAPER_MODE") == "backfill"
    run_id = str(command.get("id") or "") if command else ""
    if not re.fullmatch(r"[A-Za-z0-9_-]{6,40}", run_id):
        run_id = "adhoc-" + uuid.uuid4().hex[:12]
    pool.marathon = marathon

    def url_hash(url: str) -> str:
        import hashlib
        return hashlib.sha256((url or "").strip().encode("utf-8")).hexdigest()[:16]

    started = time.time()
    totals = {"shipped": 0, "duplicates": 0, "rejected": 0, "refused": 0, "reviewed": 0, "new_candidates": 0}
    passes = 0
    reason: str | None = None
    error: str | None = None
    pending_now = 0
    ship_error = 0
    streak: dict[str, int] = {}
    skip: set[str] = set()
    discovery_due = True  # pass 1 always reads the search-discovery feeds
    refused_all: list[str] = []
    failures_all: list[str] = []
    enrich_errors_all = 0

    def run_report(state: str, pass_no: int) -> dict | None:
        """One progress card: cumulative totals, the per-provider spend and
        the retired providers. Returns the site's answer (it carries the
        current command, so a per-pass report doubles as a stop poll).
        Skipped entirely in a dry run."""
        if DRY_RUN:
            return None
        return post_run_report({
            "id": run_id, "mode": "backfill" if marathon else "normal", "state": state,
            "pass": pass_no, "shipped": totals["shipped"], "duplicates": totals["duplicates"],
            "rejected": totals["rejected"], "refused": totals["refused"], "pending": pending_now,
            "reviewed": totals["reviewed"], "unreviewed": pool.review["unreviewed"],
            "new_candidates": totals["new_candidates"], "ai": pool.ai_summary(),
            "exhausted": sorted(pool.retired), "reason": reason, "error": error,
            "elapsed_s": int(time.time() - started),
        })

    if command or marathon:
        print(f"mode: {'BACKFILL MARATHON' if marathon else 'normal'} (run {run_id}"
              + (", requested by the AI Center)" if command else ")"))
        run_report("running", 0)

    while True:
        ran_discovery = True
        if passes:
            ran_discovery = discovery_due or passes % DISCOVERY_EVERY_N_PASSES == 0
            cmd = fetch_command()
            if cmd and cmd.get("stop"):
                reason = "stopped"
                print("stop requested from the AI Center — ending the run")
                break
            # every 5th boundary: the site's stored urls and rejection
            # memory are re-read (the key pool is built once, at the start)
            # so a long marathon sees what it shipped.
            if passes % 5 == 0:
                fresh = fetch_config()
                if fresh:
                    known_urls.update(fresh.get("known_urls") or [])
                    rejected_hashes.update(fresh.get("rejected_urls") or [])
        remaining = max(60, MARATHON_MAX_S - (time.time() - started))
        limits = {
            "enrich_limit": MARATHON_ENRICH_LIMIT if marathon else ENRICH_LIMIT,
            "review_limit": MARATHON_REVIEW_LIMIT if marathon else REVIEW_LIMIT,
            "page_fetch_limit": MARATHON_PAGE_FETCH_LIMIT if marathon else PAGE_FETCH_LIMIT,
            "page_fetch_budget_s": MARATHON_PAGE_FETCH_BUDGET_S if marathon else PAGE_FETCH_BUDGET_S,
            "ai_budget_s": min(MARATHON_PASS_AI_S, remaining) if marathon else AI_BUDGET_S,
            # v6.82.1 — the split of the pass budget (see ENRICH_BUDGET_S)
            "enrich_budget_s": min(MARATHON_ENRICH_BUDGET_S, max(60, remaining)) if marathon else ENRICH_BUDGET_S,
            "review_min_budget_s": REVIEW_MIN_BUDGET_S,
        }
        # v6.82.0 — the search-discovery feeds (zai websearch, parallel)
        # cost one AI/search call per query per pass; a marathon reads them
        # on the first pass, on every DISCOVERY_EVERY_N_PASSESth pass, and
        # once more right after a quiet pass (see the nothing_new rule).
        pass_feeds = feeds
        if marathon and not ran_discovery:
            pass_feeds = [f for f in feeds if (f.get("type") or "") not in ("websearch", "parallel")]
        try:
            tallies = run_pass(pass_feeds, pool, known_urls, rejected_hashes, skip, limits)
        except Exception as exc:  # noqa: BLE001 — the run card must learn the crash
            error = f"{type(exc).__name__}: {_redact_urls(exc)[:160]}"
            reason = "error"
            print(f"pass {passes + 1} aborted: {error}", file=sys.stderr)
            break
        passes += 1
        for k in totals:
            totals[k] += tallies[k]
        failures_all.extend(tallies["failures"])
        enrich_errors_all += tallies["enrich_errors"]
        refused_all.extend(tallies["refused_permanent"])
        for u in tallies["refused_permanent"]:
            rejected_hashes.add(url_hash(u))
        for u in tallies["transient"]:
            streak[u] = streak.get(u, 0) + 1
            if streak[u] >= STUCK_AFTER_STREAK:
                skip.add(u)
        for u in list(streak):
            if u not in tallies["transient"]:
                streak.pop(u, None)
        pending_now = len(tallies["transient"]) + len(tallies["capped"])
        if marathon:
            print(f"pass {passes}: {tallies['new_candidates']} new candidate(s), {tallies['shipped']} shipped, "
                  f"{tallies['duplicates']} duplicates, {tallies['reviewed']} reviewed, {pending_now} pending"
                  + (f", {len(skip)} stuck" if skip else ""))
        ship_error = tallies["ship_error"]
        if ship_error:
            break
        if not marathon:
            reason = "single_pass"
            break
        answer = run_report("running", passes)
        cmd = answer.get("command") if isinstance(answer, dict) else None
        if isinstance(cmd, dict) and cmd.get("stop"):
            reason = "stopped"
            print("stop requested from the AI Center — ending the run")
            break
        quiet = tallies["new_candidates"] == 0 and pending_now == 0
        # "nothing new remains": the structured lanes went quiet, and the
        # search-discovery lane — asked once more right after — found nothing
        # either. A quiet structured pass only schedules the discovery lane.
        if quiet and ran_discovery:
            reason = "nothing_new"
            break
        discovery_due = quiet
        if pool.exhausted_all() and tallies["shipped"] == 0 and tallies["duplicates"] == 0:
            reason = "ai_exhausted"
            break
        if time.time() - started >= MARATHON_MAX_S:
            reason = "wall_clock"
            break
        if passes >= MARATHON_MAX_PASSES:
            reason = "max_passes"
            break
        time.sleep(MARATHON_PASS_GAP_S)

    if DRY_RUN:
        print("DRY RUN complete — nothing shipped")
        return 0
    if ship_error and reason != "stopped":
        reason = "error"
        error = error or f"ship failed (code {ship_error})"
    run_report("error" if reason == "error" else "done", passes)
    if ship_error:
        print(f"ship failed (code {ship_error}) — {totals['shipped']} stored before the failure", file=sys.stderr)
        return ship_error
    if reason == "error":
        # a crashed pass is a failed run: the Actions check must go red
        # (exit 7 — no earlier code uses it), never a green run that
        # shipped nothing and said nothing.
        print(f"pass aborted — failing the run ({error})", file=sys.stderr)
        return 7

    # pool telemetry (best-effort, after the batches so a ship failure
    # still exits with its loud code first). v6.77.0 — the stable refusals
    # ride the same report so the edge remembers them (a refused url is
    # not re-fetched and re-reviewed every 30 minutes).
    report = pool.report()
    report["polish"]["dead_models"] = sorted(_dead_models)[:8]
    if any(s.get("calls") for s in report["providers"].values()) or report["polish"]["calls"] or report["enrich"]["calls"] or report["review"]["calls"] or refused_all:
        post_pool_report(report, refused_all)

    if totals["shipped"] == 0 and totals["duplicates"] == 0:
        # v6.64.15 (external-audit finding 6): enrichment failures were
        # logged and counted but never entered the exit verdict — a run
        # whose every discovered job died in the AI lane (with no
        # source-level exception) answered exit 0 / a green check while
        # shipping ZERO jobs. Known-url skips stay green (the site already
        # has those rows); enrichment ERRORS now fail loud with exit 6 —
        # the lane is idempotent, the next scheduled run re-scans the same
        # feeds, and a red check here surfaces real loss, not noise.
        # v6.77.0: an all-refused run is a CLEAN run — the gate did its job
        # and the next scheduled run re-scans the feeds. Failures and
        # enrich errors keep their loud codes.
        if failures_all:
            return 2
        if enrich_errors_all:
            print(f"zero jobs shipped; {enrich_errors_all} enrichment error(s) — failing the run", file=sys.stderr)
            return 6
        if totals["refused"]:
            print("zero admissible jobs — every candidate was refused by the listing standard (clean)")
        print(f"\nDONE: 0 stored, 0 duplicates, 0 rejected, {totals['refused']} below standard "
              f"({len(refused_all)} remembered), {len(failures_all)} failed sources"
              + (f", {passes} pass(es), ended: {reason}" if marathon else ""))
        return 0

    print(f"\nDONE: {totals['shipped']} stored, {totals['duplicates']} duplicates, {totals['rejected']} rejected, "
          f"{totals['refused']} below standard "
          f"({len(refused_all)} remembered), {len(failures_all)} failed sources"
          + (f", {passes} pass(es) in {int(time.time() - started)}s, ended: {reason}" if marathon else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
