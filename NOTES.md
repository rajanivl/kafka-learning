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