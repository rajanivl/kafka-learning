Part 1: Learn (about 60 min)
1. Batch vs streaming
Batch	
------
How:	Process a large chunk of data on a schedule	
Freshness	Minutes to a day old	
Claims example:	Nightly load of all claims into the warehouse for reporting	s
Typical tools	Spark, dbt, Airflow, SQL	
Trade-off:	Simpler and cheaper, but stale	

Streaming
-----------
How: Process each event as it happens
Freshness:Seconds old
Example:A new claim is flagged for fraud within second
Typical Tools:Kafka, Flink, Kafka Streams
Data Quality:Fresh, but more complex to run

Interview line: "I pick streaming only when the business needs fresh data, like fraud or customer notifications. Otherwise batch is cheaper and simpler. Most real platforms use both."

2. ETL vs ELT
ETL (Extract, Transform, Load): clean the data before loading it into the warehouse. That was common when warehouse storage and compute were expensive.
ELT (Extract, Load, Transform): load raw data first, then transform it inside the warehouse with SQL. This is the modern default, and it's exactly what dbt does.

Why ELT won: cloud warehouses (Snowflake, BigQuery, Databricks) are cheap and powerful, and keeping the raw data means you can re-run transformations when the business rules change.

3. Warehouse vs lake vs lakehouse
	Data warehouse	Data lake	Lakehouse
Stores	Clean, structured tables	Anything: raw files, JSON, images, logs	Raw files, with warehouse-like tables on top
Format	Proprietary	Open files (Parquet, JSON, CSV) on cheap storage (S3, ADLS)	Open table formats (Delta Lake, Apache Iceberg)
Good for	Reporting and BI	Cheap storage, data science	Both, on one copy of the data
Examples	Snowflake, Redshift, Synapse	S3 or ADLS on their own	Databricks, Iceberg on S3, Microsoft Fabric
4. The medallion pattern: bronze, silver, gold

A common way to organize a lake or lakehouse:

Bronze: raw data, exactly as it arrived (claim events straight from Kafka)
Silver: cleaned, deduplicated and joined (one row per claim event, valid fields)
Gold: business-ready tables (fact_claim, monthly claims by state, adjuster workload)

Your Week 2 project follows this: raw tables → dbt staging → fact_claim.

5. Lambda vs kappa architecture
Lambda: two separate paths. A batch layer recomputes accurate results, and a streaming layer gives fast but approximate results. It's powerful, but you maintain the same logic twice.
Kappa: streaming only. Everything is an event in Kafka, and you rebuild results by replaying the log. Simpler, and it relies on Kafka's retention and replay.

Interview line: "Today most teams land somewhere in between. Kafka feeds both real-time consumers and the lakehouse, and batch jobs handle heavy history and reporting."

6. The parts of every data platform

Sources → Ingestion → Storage → Transformation → Serving, with orchestration, quality, governance and observability running across all of them.

That one line is a great skeleton for any system design answer. You'll use it again on December 18.

Part 2: Hands-on 

Exercise: map your current claims world onto that skeleton. Draw it on paper, in Mural, or as a table. Fill in each layer from what you know at work:

Layer	Your claims world (fill in)
Sources	e.g. claims system, policy admin, CCC ONE estimates, payments…
Ingestion	How does data move today? Batch files, APIs, messaging?
Storage	Where does it land? Databases, warehouse, lake?
Transformation	Who cleans and models it? With what?
Serving	Who uses it? Reports, adjuster screens, partners?
Cross-cutting	How are quality, access and monitoring handled?

Then answer three questions:

Which data is batch today that would benefit from being streaming?
Is the reporting side more ETL or ELT?
Where would Kafka fit in this picture?

This turns into a strong interview story: "Here's how I'd modernize our claims data flow."

-------------------------------------------
Day 2:
-----------------------------------------

Key ideas to say out loud:

SQL: strict schema, strong consistency, transactions (ACID). Choose it for money and core records.
NoSQL: flexible schema, scales across machines more easily, and often trades strict consistency for speed and availability. Choose it for very high volume, flexible structures or special access patterns.
CAP theorem (the short version): when a network splits, a distributed database has to choose between staying consistent and staying available. SQL databases usually favor consistency; many NoSQL databases favor availability.

Interview line: "I default to relational for core claims and payments because of transactions and consistency. I'd use a document store when the structure varies a lot, Redis to cache hot lookups like policy data, and a graph database for fraud-ring analysis."
## Day 5 – Spark and orchestration

### Spark basics
- **Spark** = distributed processing engine. Splits data into **partitions** and processes them in parallel. Standard for large batch jobs (history, gold tables, ML prep).
- **Driver** plans the work; **executors** do it. Action → job → stages (split at each shuffle) → one task per partition.
- **Lazy evaluation:** transformations (filter, select, join, groupBy) only build a plan; actions (count, show, collect, write) run it. Lets the **Catalyst** optimizer push filters down, prune columns and pick join strategies. Check with `.explain()`. Use `.cache()` if a result is reused.

### Narrow vs wide
- **Narrow** (filter, select, withColumn): no data movement, cheap.
- **Wide** (groupBy, join, distinct, orderBy): **shuffle**, rows move across the network so matching keys meet. Shows as `Exchange` in the plan. #1 cause of slow jobs.
- **Reduce shuffles:** broadcast small tables, filter/select early, aggregate before joining, avoid extra distinct/orderBy/repartition, tune `spark.sql.shuffle.partitions` (default 200), use AQE.

### Joins and skew
- **Broadcast join:** small table (e.g. dim_policy) copied to every executor, no shuffle of the big table. Auto under 10 MB (`autoBroadcastJoinThreshold`), or force with `F.broadcast(df)`. Don't broadcast big tables.
- **Sort-merge join:** both sides shuffled and sorted. For two big tables.
- **Skew:** one task runs far longer, because one key has far more rows (e.g. a huge fleet policy). Confirm in Spark UI → Stages. Fix: AQE skew join, broadcast, salting, handle hot keys separately, check for NULL/UNKNOWN keys.

### Partitions and files
- `repartition(n)` = full shuffle (even spread / more parallelism). `coalesce(n)` = no shuffle (fewer partitions/files).
- Write with `partitionBy("loss_month")` → one folder per month → partition pruning (`PartitionFilters` in the plan).
- **Small files problem:** too many tiny files slow reads. Aim for ~100 MB–1 GB files.

### Orchestration (Airflow)
- **Orchestrator** = runs pipeline steps in order, on a schedule, with retries and alerts. Airflow is most common (also ADF, Step Functions, Dagster, Prefect).
- **DAG** = tasks + dependencies. **Schedule** = @daily / cron. **Logical date (`ds`)** = the date a run is *for*.
- **Retries with backoff** for temporary failures. **Catchup / backfill** = rerun past dates. **Sensor** = wait for a file/event. **Alerts** on failure (deadline alerts replace SLAs in newer Airflow).
- **Data quality gate** before publishing, so bad data never reaches reports.

### Idempotency (most important)
- Same result no matter how many times a task runs for the same date.
- ❌ plain INSERT/append, or using NOW() → duplicates/wrong day on rerun.
- ✅ overwrite that day's partition, DELETE-then-INSERT in one transaction, or MERGE/upsert; use `ds`, not NOW().
- Makes **retries and backfills safe**. Same idea as Day 4's idempotent Kafka consumer, applied to batch.

### Interview lines
- "I use Spark for large batch transformations. Most performance work is minimizing shuffles: broadcasting small dimensions, filtering early, handling skew, and writing partitioned Parquet with sensible file sizes. I check the plan for Exchange steps and use the Spark UI to find slow stages."
- "Every task is idempotent: it replaces only its own date's data, so retries and backfills are safe. I add retries with backoff, a data quality gate before publishing, and alerts on failure."

### My results
- Broadcast join time: ___ s | Sort-merge join time: ___ s
- Month folders written: ___
- What I saw in the Spark UI: ___
