"""
Day 4: How Flink-style event-time windows and watermarks work (pure Python, no Kafka).

Question: "How many claims were filed per minute?"

Events arrive OUT OF ORDER, like real streams (mobile apps, retries, vendor delays).
We count by EVENT TIME (when the claim was filed), not arrival time.

- Tumbling window: fixed 1-minute buckets [10:00, 10:01), [10:01, 10:02), ...
- Watermark: "I believe I've now seen everything up to time X."
    watermark = latest event time seen - allowed lateness (10 seconds)
- A window is CLOSED (result emitted) once the watermark passes its end.
- An event that arrives after its window closed is LATE -> sent to a side output.

Run:
    python day4_windows.py
"""

from datetime import datetime, timedelta

ALLOWED_LATENESS = timedelta(seconds=10)
WINDOW = timedelta(minutes=1)


def t(hms: str) -> datetime:
    return datetime.strptime(f"2026-12-07 {hms}", "%Y-%m-%d %H:%M:%S")


# (claim_id, event_time) in the order they ARRIVE
arrivals = [
    ("C-1", t("10:00:05")),
    ("C-2", t("10:00:20")),
    ("C-3", t("10:00:50")),
    ("C-4", t("10:01:02")),
    ("C-5", t("10:00:58")),   # out of order, but its window is still open -> counted
    ("C-6", t("10:01:30")),   # pushes the watermark past 10:01 -> window 10:00 closes
    ("C-7", t("10:00:59")),   # too late: window 10:00 already closed -> side output
    ("C-8", t("10:01:45")),
    ("C-9", t("10:02:15")),   # pushes the watermark past 10:02 -> window 10:01 closes
]


def window_start(ts: datetime) -> datetime:
    return ts.replace(second=0)


open_windows: dict[datetime, list[str]] = {}
closed: set[datetime] = set()
late_events: list[str] = []
max_event_time = datetime.min

print(f"{'arrival':<8}{'claim':<6}{'event time':<11}{'watermark':<11}what happens")
print("-" * 72)

for n, (claim, ts) in enumerate(arrivals, start=1):
    start = window_start(ts)

    if start in closed:
        late_events.append(claim)
        action = f"LATE -> side output (window {start:%H:%M} already closed)"
    else:
        open_windows.setdefault(start, []).append(claim)
        action = f"added to window {start:%H:%M}"

    max_event_time = max(max_event_time, ts)
    watermark = max_event_time - ALLOWED_LATENESS
    print(f"{n:<8}{claim:<6}{ts:%H:%M:%S}   {watermark:%H:%M:%S}   {action}")

    # Close every window whose end is at or before the watermark
    for w_start in sorted(open_windows):
        if w_start + WINDOW <= watermark:
            claims = open_windows.pop(w_start)
            closed.add(w_start)
            print(f"{'':<8}>>> EMIT window {w_start:%H:%M}-{w_start + WINDOW:%H:%M}: "
                  f"{len(claims)} claims {claims}")

print("-" * 72)
print("End of stream: flush the windows that are still open")
for w_start in sorted(open_windows):
    claims = open_windows[w_start]
    print(f"{'':<8}>>> EMIT window {w_start:%H:%M}-{w_start + WINDOW:%H:%M}: "
          f"{len(claims)} claims {claims}")

print(f"\nLate events (side output, e.g. a 'claims.late' topic for reconciliation): {late_events}")
print("\nTry it: change ALLOWED_LATENESS to 40 seconds and run again. What happens to C-7?")
