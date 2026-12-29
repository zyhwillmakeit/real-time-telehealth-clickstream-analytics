# Watermark, deduplication and insert-only merge

Status: implemented and tested on local Spark 4.0.1 with Delta 4.0.0. **Not yet run
in Databricks**; the cloud checks below are pending.

## Direction

`silver.classified_deliveries` where `route='valid'` → 30-minute watermark on
`event_time` → deduplication by `event_id` → insert-only merge →
`silver.clickstream_events`.

The stream reads the physical `classified_deliveries` table, not the view. Code is in
[`silver_events.py`](../../telehealth/streaming/silver_events.py) and the runnable
notebook is [`deduplicate_events.py`](../../notebooks/deduplicate_events.py).

## Why there are two layers

| Layer | Handles | Cannot handle |
|---|---|---|
| `dropDuplicatesWithinWatermark("event_id")` | Retries inside the window, with state that expires | Anything after state is lost or expired |
| `MERGE ... WHEN NOT MATCHED THEN INSERT` | Batch retry after a crash, replay from a new checkpoint, batch repair | Events the watermark already dropped |

The target has `delta.appendOnly=true`, so Delta itself rejects updates and deletes.
The first accepted delivery wins. A later delivery with the same `event_id` but a
different payload is not loaded; finding such conflicts belongs to reconciliation.

A valid row whose JSON cannot be read back stops the batch. S02 already accepted
it, so this is a pipeline defect rather than bad customer data.

## Watermark behavior to expect

- The watermark is the maximum `event_time` seen, minus 30 minutes, and applies from
  the next batch. It never moves backwards and is kept in the checkpoint.
- An event older than the watermark is omitted from `clickstream_events` even if it
  was never seen before. It stays in `classified_deliveries`. Running it through
  `merge_events` as a batch restores it; the scheduled repair job is planned.
- **Fixed-date fixtures:** the simulator starts at 2026-09-12 by default. After one
  run, sending an earlier or overlapping period to the same stream makes most of it
  late. Use a later `--start-at`, or an isolated source, target and checkpoint.
- **Large first backfill:** Delta reads files in commit order, up to 1,000 files per
  batch. A backlog split across batches can advance the watermark past events that
  have not been read yet. This was reproduced locally with one file per batch. The
  `withEventTimeOrder` option did not change the result on open-source Delta; its
  effect on Databricks is untested. Check `dropped_by_watermark` after a backfill.

`dropped_by_watermark` is an engine counter for one run. Do not report it as the
business late-delivery rate.

## What to do in Databricks

1. Sync the repository and open the notebook on the cluster accepted for validation. Runtime 13.3 LTS
   or later is required for `dropDuplicatesWithinWatermark`.
2. Check the `source`, `target` and `checkpoint` widgets. Use a new checkpoint; never
   reuse S01 or S02.
3. Stop S02, run the notebook, and save both printed results. Expect
   `unexpected = 0`, `duplicate_ids = 0`, and `missing = 0` or fully explained.
4. Run it again unchanged. The query ID must stay the same, the run ID must change,
   `input_rows` must be 0 and `stored_events` must not grow.
5. Run it on the six-delivery boundary source with a separate target and checkpoint:
   4 valid deliveries must become 3 unique events.

Changing the state key or the delay requires a new checkpoint version and controlled
replay. Replay into the same table is safe because of the merge.

## Local verification

```bash
pip install -r requirements.txt -r requirements-spark-test.txt
python -m pytest -q tests/test_silver_events.py
```

Needs Java 17 or 21 and Maven Central access on first run; the tests are skipped if
PySpark is absent. They cover duplicates within and across batches, restart,
late-event omission and repair, replay from a new checkpoint, a crash between the
merge and the checkpoint commit, mutation rejection, and unreadable rows. Controlled
arrival order on both sides of the 30-minute boundary is the next work item.
