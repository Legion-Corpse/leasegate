-- Athena, workgroup "leasegate", database "leasegate". Stream retries can write a step twice,
-- so every query dedupes on (run, step) first.

-- 1. Spend by agent and tool, last 7 days
WITH steps AS (
  SELECT DISTINCT run, step, state, agent, tenant, tool, cost_micros
  FROM steps WHERE dt >= date_format(current_date - interval '7' day, '%Y-%m-%d')
)
SELECT tenant, agent, tool, count(*) AS calls, sum(cost_micros) / 1e6 AS usd
FROM steps GROUP BY 1, 2, 3 ORDER BY usd DESC;

-- 2. Steps waiting on reconciliation (UNKNOWN and never later completed)
SELECT run, step, agent, tool, error, from_unixtime(ended_at) AS at
FROM steps s
WHERE state = 'UNKNOWN'
  AND NOT EXISTS (SELECT 1 FROM steps c WHERE c.run = s.run AND c.step = s.step AND c.state = 'COMPLETED')
ORDER BY at DESC;

-- 3. Most expensive runs today
SELECT run, tenant, count(DISTINCT step) AS steps, sum(cost_micros) / 1e6 AS usd
FROM (SELECT DISTINCT run, step, tenant, cost_micros FROM steps
      WHERE dt = date_format(current_date, '%Y-%m-%d') AND state = 'COMPLETED')
GROUP BY 1, 2 ORDER BY usd DESC LIMIT 20;
