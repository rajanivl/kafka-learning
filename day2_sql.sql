CREATE TABLE claims (
  claim_id      SERIAL PRIMARY KEY,
  policy_number TEXT,
  claim_type    TEXT,
  amount        NUMERIC(10,2),
  loss_date     DATE
);

INSERT INTO claims (policy_number, claim_type, amount, loss_date)
SELECT
  'P-' || (floor(random() * 50000))::int,
  (ARRAY['auto','property','injury'])[1 + floor(random() * 3)::int],
  round((random() * 50000)::numeric, 2),
  DATE '2026-01-01' + floor(random() * 330)::int
FROM generate_series(1, 200000);

CREATE TABLE claim_events (
  claim_id   INT,
  status     TEXT,
  event_time TIMESTAMP
);

INSERT INTO claim_events
SELECT x.c, s.status,
       TIMESTAMP '2026-01-01' + (x.c || ' minutes')::interval + (s.n || ' days')::interval
FROM (SELECT c, 1 + floor(random() * 4)::int AS max_n
      FROM generate_series(1, 50000) c) x
CROSS JOIN (VALUES (1,'Filed'),(2,'Assessed'),(3,'Approved'),(4,'Paid')) s(n, status)
WHERE s.n <= x.max_n;

SELECT COUNT(*) FROM claims;
SELECT * FROM claim_events WHERE claim_id = 1;

WITH type_avg AS (
  SELECT claim_type, AVG(amount) AS avg_amount
  FROM claims
  GROUP BY claim_type
),
overall AS (
  SELECT AVG(amount) AS overall_avg FROM claims
)
SELECT t.claim_type, round(t.avg_amount, 2)
FROM type_avg t, overall o
WHERE t.avg_amount > o.overall_avg;

WITH ranked AS (
  SELECT claim_id, status, event_time,
         ROW_NUMBER() OVER (PARTITION BY claim_id ORDER BY event_time DESC) AS rn
  FROM claim_events
)
SELECT status, COUNT(*) AS claims
FROM ranked
WHERE rn = 1
GROUP BY status
ORDER BY claims DESC;

SELECT * FROM (
  SELECT claim_id, claim_type, amount,
         RANK() OVER (PARTITION BY claim_type ORDER BY amount DESC) AS rnk
  FROM claims
) t
WHERE rnk <= 3;

SELECT loss_date,
       SUM(amount) AS daily_total,
       SUM(SUM(amount)) OVER (ORDER BY loss_date) AS running_total
FROM claims
WHERE loss_date < '2026-02-01'
GROUP BY loss_date
ORDER BY loss_date;

CREATE INDEX idx_claims_policy ON claims(policy_number);

EXPLAIN ANALYZE
SELECT * FROM claims WHERE policy_number = 'P-12345';