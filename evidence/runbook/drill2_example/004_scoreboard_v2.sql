-- 004
\set ON_ERROR_STOP on
SELECT to_regclass('scoreboard_v1') IS NULL AS todo \gset
\if :todo
BEGIN;
DROP TABLE IF EXISTS scoreboard_v2;
CREATE TABLE scoreboard_v2 (
    minute     timestamptz NOT NULL
        CHECK (minute = date_bin('5 minutes', minute, timestamptz '2000-01-01 00:00+00')),  -- RULE; stops old code writing here
    category   text        NOT NULL,
    event_type text        NOT NULL,
    n          bigint      NOT NULL,
    PRIMARY KEY (minute, category, event_type)
);
INSERT INTO scoreboard_v2
SELECT date_bin('5 minutes', event_time, timestamptz '2000-01-01 00:00+00'), category, event_type, count(*)  -- RULE
FROM raw_events GROUP BY 1, 2, 3;
COMMIT;
\endif
