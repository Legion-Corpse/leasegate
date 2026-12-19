-- Athena, workgroup "leasegate", database "leasegate".
-- A step can have several rows (UNKNOWN then COMPLETED, IN_FLIGHT refunded then retried, stream retries),
-- so every query first keeps the latest row per (run, step) by k: the row's stream time and sequence number (seq),
-- or, for rows written before seq existed, its end time padded to sort below them.
-- COMPLETED and UNKNOWN are charged; REFUNDED isn't. A step belongs to the day it started: its later rows
-- (a resolve days afterwards) land in later partitions, so the scans look back a week further than they report.

-- 1. Spend by agent and tool, steps started in the last 7 days
WITH latest AS (
  SELECT run, step, max_by(state, k) AS state, max_by(cost_micros, k) AS cost_micros,
         max_by(tenant, k) AS tenant, max_by(agent, k) AS agent, max_by(tool, k) AS tool,
         max_by(started_at, k) AS started_at
  FROM (SELECT *, coalesce(seq, lpad(cast(ended_at AS varchar), 12, '0')) AS k FROM steps) WHERE dt >= date_format(current_date - interval '14' day, '%Y-%m-%d')
  GROUP BY run, step
)
SELECT tenant, agent, tool, count(*) AS calls, sum(cost_micros) / 1e6 AS usd
FROM latest
WHERE state IN ('COMPLETED', 'UNKNOWN')
  AND started_at >= to_unixtime(CAST(current_date - interval '7' day AS timestamp))
GROUP BY 1, 2, 3 ORDER BY usd DESC;

-- 2. Steps waiting on reconciliation (latest state is UNKNOWN)
SELECT run, step, agent, tool, error, from_unixtime(at) AS at
FROM (SELECT run, step, max_by(state, k) AS state, max_by(error, k) AS error,
             max_by(agent, k) AS agent, max_by(tool, k) AS tool, max(ended_at) AS at
      FROM (SELECT *, coalesce(seq, lpad(cast(ended_at AS varchar), 12, '0')) AS k FROM steps) GROUP BY run, step)
WHERE state = 'UNKNOWN'
ORDER BY at DESC;

-- 3. Most expensive runs among steps started today
SELECT run, tenant, count(*) AS steps, sum(cost_micros) / 1e6 AS usd
FROM (SELECT run, step, max_by(state, k) AS state, max_by(cost_micros, k) AS cost_micros,
             max_by(tenant, k) AS tenant, max_by(started_at, k) AS started_at
      FROM (SELECT *, coalesce(seq, lpad(cast(ended_at AS varchar), 12, '0')) AS k FROM steps) WHERE dt >= date_format(current_date - interval '7' day, '%Y-%m-%d') GROUP BY run, step)
WHERE state IN ('COMPLETED', 'UNKNOWN') AND started_at >= to_unixtime(CAST(current_date AS timestamp))
GROUP BY 1, 2 ORDER BY usd DESC LIMIT 20;
