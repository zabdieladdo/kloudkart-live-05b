r"""Runs the job's routing transaction on a batch left in stg_events, each statement under
EXPLAIN (ANALYZE, BUFFERS), then rolls back. Run in the Spark container, against a throwaway database:
    docker compose exec -T -e PGDATABASE=<db> spark bash -c \
        'PYTHONPATH=$(echo $SPARK_HOME/python $SPARK_HOME/python/lib/py4j-*.zip | tr " " :) python3 -' < tools/explain_routing.py
Prints a time per statement, then the plans of the statements that took over 0.5 s (--all prints every plan)."""
import re
import sys
import time

sys.path.insert(0, "/opt/kloudkart/jobs")
import psycopg  # noqa: E402
import stream_events as job  # noqa: E402

steps, plans = [], []
with psycopg.connect() as conn, conn.cursor() as cur:
    q, b, n = cur.execute("SELECT query_id, batch_id, count(*) FROM stg_events GROUP BY 1, 2").fetchone()
    key = {"q": q, "b": b}

    def run(name, sql, params=None):
        started = time.monotonic()
        if re.match(r"\s*(CREATE (UNIQUE )?INDEX|ANALYZE|CREATE TEMP TABLE stored)", sql):
            cur.execute(sql)
            plan = []
        else:
            plan = [r[0] for r in cur.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql, params).fetchall()]
        steps.append((name, time.monotonic() - started))
        plans.append((name, steps[-1][1], plan))

    cur.execute("SELECT pg_advisory_xact_lock(%s)", (job.WRITER_LOCK,))
    cur.execute(job.CLAIM, key)
    run("ROUTE_BY_LINE", job.ROUTE_BY_LINE, key)
    for s in job.PREPARE:
        run("PREPARE: " + " ".join(s.split())[:45], s)
    rounds = 0
    while cur.execute(job.OPEN_LINES).fetchone()[0]:
        rounds += 1
        for name in ("ROUTE_KNOWN_IDS", "ROUTE_KNOWN_CONTENT", "STORE_NEW", "MARK_STORED"):
            run(f"round {rounds} {name}", getattr(job, name))
    run("MOVE_SCOREBOARD", job.MOVE_SCOREBOARD)
    run("LOG_LATE", job.LOG_LATE, {"log": job.LATE_LOG_SECONDS, "settled": job.SETTLED_SECONDS})
    run("QUARANTINE_AND_COUNT", job.QUARANTINE_AND_COUNT, key)
    run("CLEAR_STAGING", job.CLEAR_STAGING, key)
    conn.rollback()

total = sum(t for _, t in steps)
print(f"batch of {n} lines, {rounds} rounds, {total:.2f} s in all; rolled back")
for name, t in steps:
    print(f"  {t:8.3f} s  {t / total:5.1%}  {name}")
for name, t, plan in plans:
    if plan and (t > 0.5 or "--all" in sys.argv):
        print(f"\n== {name}, {t:.2f} s\n" + "\n".join("  " + line[:230] for line in plan))
