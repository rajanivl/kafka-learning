"""
Day 4: At-least-once consumer with idempotent processing and a dead-letter topic.

What it does for each message on 'claims.events':
  1. Bad JSON           -> send to 'claims.dead-letter', commit, move on
  2. Already-seen event -> skip it (duplicate), commit
  3. New event          -> save to a local SQLite "database", THEN commit the offset

Committing only AFTER saving = at-least-once delivery.
Skipping events we've already saved = idempotent processing.
Together they give "effectively exactly-once" results.

Run (Ubuntu, project folder, .venv active):
    python day4_consumer.py                  # process everything, Ctrl+C to stop
    python day4_consumer.py --crash-after 5  # simulate a crash before committing
"""

import argparse
import json
import os
import sqlite3
import sys

from confluent_kafka import Consumer, Producer

TOPIC = "claims.events"
DLQ_TOPIC = "claims.dead-letter"
DB_PATH = "day4_state.db"

parser = argparse.ArgumentParser()
parser.add_argument("--crash-after", type=int, default=0,
                    help="save N new events, then exit WITHOUT committing the last offset")
parser.add_argument("--group", default="claims-processor", help="consumer group id")
args = parser.parse_args()

# --- Local "database" so you can see what was processed --------------------
db = sqlite3.connect(DB_PATH)
db.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY)")
db.execute("""CREATE TABLE IF NOT EXISTS claim_status (
                claim_id TEXT PRIMARY KEY, status TEXT, event_time TEXT)""")
db.commit()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": args.group,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,   # WE decide when an offset is committed
})
dlq_producer = Producer({"bootstrap.servers": "localhost:9092"})
consumer.subscribe([TOPIC])

counts = {"new": 0, "duplicate": 0, "dead_letter": 0}
print(f"Consuming '{TOPIC}' as group '{args.group}'... Ctrl+C to stop.")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Kafka error: {msg.error()}")
            continue

        where = f"p{msg.partition()}@{msg.offset()}"

        # 1. Poison message -> dead-letter topic (keep the original bytes + the reason)
        try:
            event = json.loads(msg.value())
        except (json.JSONDecodeError, TypeError) as exc:
            dlq_producer.produce(
                DLQ_TOPIC, key=msg.key(), value=msg.value(),
                headers={"error": str(exc), "source": f"{TOPIC} {where}"},
            )
            dlq_producer.flush()
            counts["dead_letter"] += 1
            print(f"  {where}  DEAD-LETTER  {msg.value()[:30]!r}")
            consumer.commit(message=msg, asynchronous=False)
            continue

        # 2. Duplicate? (same event_id already saved) -> skip
        seen = db.execute("SELECT 1 FROM processed_events WHERE event_id = ?",
                          (event["event_id"],)).fetchone()
        if seen:
            counts["duplicate"] += 1
            print(f"  {where}  DUPLICATE    {event['claim_id']} {event['status']} (skipped)")
            consumer.commit(message=msg, asynchronous=False)
            continue

        # 3. New event -> save it (event + latest status per claim) in ONE transaction
        with db:
            db.execute("INSERT INTO processed_events VALUES (?)", (event["event_id"],))
            db.execute("""
                INSERT INTO claim_status (claim_id, status, event_time) VALUES (?, ?, ?)
                ON CONFLICT(claim_id) DO UPDATE SET status = excluded.status,
                                                    event_time = excluded.event_time
                WHERE excluded.event_time > claim_status.event_time
            """, (event["claim_id"], event["status"], event["event_time"]))
        counts["new"] += 1
        print(f"  {where}  SAVED        {event['claim_id']} {event['status']}")

        # Simulated crash: the data is saved, but the offset is NOT committed.
        if args.crash_after and counts["new"] >= args.crash_after:
            print("\n*** Simulated crash: saved the event but did NOT commit the offset. ***")
            print("*** Run the consumer again and watch that message come back as a DUPLICATE. ***")
            db.close()
            os._exit(1)   # exit immediately, like a real crash (no clean shutdown)

        # Commit only AFTER the save succeeded -> at-least-once
        consumer.commit(message=msg, asynchronous=False)

except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    print(f"\nSummary: {counts['new']} new, {counts['duplicate']} duplicates skipped, "
          f"{counts['dead_letter']} sent to dead-letter")
    rows = db.execute("SELECT status, COUNT(*) FROM claim_status GROUP BY status").fetchall()
    print("Latest status per claim:", dict(rows))
    db.close()
    sys.exit(0)
