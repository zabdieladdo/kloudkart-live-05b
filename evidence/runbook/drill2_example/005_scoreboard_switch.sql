-- 005
\set ON_ERROR_STOP on
SELECT to_regclass('scoreboard_v1') IS NULL AS todo \gset
BEGIN;
\if :todo
LOCK TABLE raw_events IN SHARE MODE;
DO $$ BEGIN
    IF (SELECT coalesce(sum(n), 0) FROM scoreboard_v2) <> (SELECT count(*) FROM raw_events) THEN
        RAISE EXCEPTION 'scoreboard_v2 does not equal raw_events; not switched';
    END IF;
END $$;
ALTER TABLE scoreboard    RENAME TO scoreboard_v1;
ALTER TABLE scoreboard_v2 RENAME TO scoreboard;
\endif
-- The view must be recreated: after a rename it would keep reading the old table.
CREATE OR REPLACE VIEW settled_minutes AS
SELECT DISTINCT minute, minute + interval '35 minutes' AS settled_at      -- RULE: bucket length + 30 minutes
FROM scoreboard
WHERE minute <= now() - interval '35 minutes';                            -- RULE
COMMIT;
