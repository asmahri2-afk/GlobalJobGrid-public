-- gjg-job-trimmer — schema.sql
-- The audit table the site's engine (functions/api/_lib/revise.js) already
-- maintains in D1. Run this ONCE in the Supabase SQL editor ONLY IF the
-- script reports "job_revisions is missing in Supabase" — most production
-- databases already have it (the site's revision lane probes for it).
-- Without it the fixes still apply, but WITHOUT the audit trail.

CREATE TABLE IF NOT EXISTS job_revisions (
    job_id        INTEGER PRIMARY KEY,
    orig_description TEXT NOT NULL,
    orig_rich     INTEGER DEFAULT 0,
    mode          TEXT,
    provider      TEXT,
    revised_at    INTEGER
);

-- The rows the script touches must exist on the jobs table already (the
-- site's own schema guarantees them); this is just the belt-and-braces
-- shape for reference:
--   jobs.id           INTEGER PRIMARY KEY
--   jobs.description  TEXT
--   jobs.rich         INTEGER DEFAULT 0
--   jobs.hidden       INTEGER DEFAULT 0
--   jobs.posted_by    INTEGER NULL   (NULL = auto-scraped, the script's only target)
