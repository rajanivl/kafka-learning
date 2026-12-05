-- =====================================================================
-- Day 3: Star schema + SCD Type 2 for claims
-- Run inside Postgres (psql). Needs the `claims` table from Day 2.
-- Safe to re-run: Step 0 drops and rebuilds the dw schema.
-- =====================================================================


-- ---------------------------------------------------------------------
-- Step 0: Fresh warehouse schema
-- ---------------------------------------------------------------------
DROP SCHEMA IF EXISTS dw CASCADE;
CREATE SCHEMA dw;


-- ---------------------------------------------------------------------
-- Step 1: Date dimension (one row per day of 2026)
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_date AS
SELECT
  to_char(d, 'YYYYMMDD')::int      AS date_key,
  d::date                          AS full_date,
  EXTRACT(year  FROM d)::int       AS year,
  EXTRACT(month FROM d)::int       AS month,
  to_char(d, 'Mon')                AS month_name,
  to_char(d, 'Dy')                 AS day_name,
  EXTRACT(isodow FROM d) IN (6, 7) AS is_weekend
FROM generate_series('2026-01-01'::date, '2026-12-31'::date, '1 day') d;

SELECT * FROM dw.dim_date LIMIT 5;


-- ---------------------------------------------------------------------
-- Step 2: Policy dimension, built for SCD Type 2
--   policy_key    = surrogate key (made by the warehouse)
--   policy_number = natural key (from the source system)
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_policy (
  policy_key     SERIAL PRIMARY KEY,
  policy_number  TEXT,
  policy_type    TEXT,
  deductible     INT,
  valid_from     DATE,
  valid_to       DATE,
  is_current     BOOLEAN
);

INSERT INTO dw.dim_policy (policy_number, policy_type, deductible, valid_from, valid_to, is_current)
SELECT policy_number,
       (ARRAY['Auto','Homeowners','Renters'])[1 + floor(random() * 3)::int],
       (ARRAY[250, 500, 1000])[1 + floor(random() * 3)::int],
       DATE '2026-01-01', DATE '9999-12-31', TRUE
FROM (SELECT DISTINCT policy_number FROM claims) p;


-- ---------------------------------------------------------------------
-- Step 3: Customer dimension (one customer per policy, to keep it simple)
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_customer AS
SELECT ROW_NUMBER() OVER (ORDER BY policy_number)                     AS customer_key,
       'CU-' || substring(policy_number FROM 3)                        AS customer_id,
       policy_number,
       (ARRAY['IL','TX','NY','FL','OH'])[1 + floor(random() * 5)::int] AS state
FROM (SELECT DISTINCT policy_number FROM claims) p;


-- ---------------------------------------------------------------------
-- Step 4: SCD Type 2 in action
-- Pick a policy that has claims both before AND after July 1,
-- then change its deductible to $2,000 from July 1.
-- ---------------------------------------------------------------------
CREATE TEMP TABLE scd_demo AS
SELECT policy_number
FROM claims
GROUP BY policy_number
HAVING MIN(loss_date) < DATE '2026-07-01'
   AND MAX(loss_date) >= DATE '2026-07-01'
LIMIT 1;

SELECT policy_number AS scd_demo_policy FROM scd_demo;

-- 4a. Close the current version
UPDATE dw.dim_policy
SET valid_to = DATE '2026-06-30', is_current = FALSE
WHERE policy_number = (SELECT policy_number FROM scd_demo)
  AND is_current;

-- 4b. Insert the new version
INSERT INTO dw.dim_policy (policy_number, policy_type, deductible, valid_from, valid_to, is_current)
SELECT policy_number, policy_type, 2000, DATE '2026-07-01', DATE '9999-12-31', TRUE
FROM dw.dim_policy
WHERE policy_number = (SELECT policy_number FROM scd_demo)
  AND valid_to = DATE '2026-06-30';

-- 4c. See both versions
SELECT *
FROM dw.dim_policy
WHERE policy_number = (SELECT policy_number FROM scd_demo)
ORDER BY valid_from;


-- ---------------------------------------------------------------------
-- Step 5: Fact table, joined to the policy version active on the loss date
-- ---------------------------------------------------------------------
CREATE TABLE dw.fact_claim AS
SELECT
  c.claim_id,
  to_char(c.loss_date, 'YYYYMMDD')::int AS date_key,
  p.policy_key,
  cu.customer_key,
  c.claim_type,
  c.amount AS claim_amount
FROM claims c
JOIN dw.dim_policy p
  ON p.policy_number = c.policy_number
 AND c.loss_date BETWEEN p.valid_from AND p.valid_to
JOIN dw.dim_customer cu
  ON cu.policy_number = c.policy_number;

-- Should match the claims table (200,000)
SELECT COUNT(*) AS fact_rows FROM dw.fact_claim;


-- ---------------------------------------------------------------------
-- Step 6: Check SCD Type 2 worked
-- Claims before July -> old deductible; July onward -> $2,000
-- ---------------------------------------------------------------------
SELECT f.claim_id, d.full_date, p.deductible, p.valid_from, p.valid_to
FROM dw.fact_claim f
JOIN dw.dim_policy p ON p.policy_key = f.policy_key
JOIN dw.dim_date d   ON d.date_key   = f.date_key
WHERE p.policy_number = (SELECT policy_number FROM scd_demo)
ORDER BY d.full_date;


-- ---------------------------------------------------------------------
-- Step 7: Typical analytics query on the star schema
-- Claim totals by month, policy type and state (November)
-- ---------------------------------------------------------------------
SELECT d.month_name, p.policy_type, cu.state,
       COUNT(*)                      AS claims,
       round(SUM(f.claim_amount), 0) AS total_amount
FROM dw.fact_claim f
JOIN dw.dim_date d      ON d.date_key      = f.date_key
JOIN dw.dim_policy p    ON p.policy_key    = f.policy_key
JOIN dw.dim_customer cu ON cu.customer_key = f.customer_key
WHERE d.month = 11
GROUP BY d.month_name, p.policy_type, cu.state
ORDER BY total_amount DESC
LIMIT 10;
