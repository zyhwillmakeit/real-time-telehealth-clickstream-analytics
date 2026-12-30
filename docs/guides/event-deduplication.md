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

- The watermark is the maximum `event_time` seen, cut to milliseconds, minus 30
  minutes. It applies from the next batch, never moves backwards and is kept in the
  checkpoint.
- An event exactly 30 minutes behind the maximum is dropped; one microsecond newer is
  kept. Order inside one batch does not matter.
- An event at or behind the watermark is omitted from `clickstream_events` even if it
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

## Reconciliation

[`reconciliation.py`](../../telehealth/streaming/reconciliation.py) compares valid
deliveries with stored events. It only reads, and the notebook runs it after S03.

| Status | Meaning | Action |
|---|---|---|
| `PASS` | Every valid event is stored exactly once | None |
| `REVIEW` | `missing_late` events were dropped by the watermark, or `conflicting_ids` reused an event ID with new content | Repair late events; investigate conflicts at the producer |
| `FAILED` | `missing_unexplained`, `unexpected` or `duplicate_rows` is not zero | Keep the checkpoint and investigate |

A missing event counts as late only if the watermark could have dropped it. The
watermark is rebuilt from the newest stored event, so no checkpoint access is needed.
A retry collected at a different `received_at` is not a conflict.

Stop S02 and S03 first: a delivery that S03 has not read yet looks like a lost event.
`missing_events` returns the rows to repair, and `merge_events` stores them. Running
that on a schedule, with a fixed input boundary, is planned under milestone M5.

## What to do in Databricks

1. Sync the repository and open the notebook on the cluster accepted for validation. Runtime 13.3 LTS
   or later is required for `dropDuplicatesWithinWatermark`.
2. Check the `source`, `target` and `checkpoint` widgets. Use a new checkpoint; never
   reuse S01 or S02.
3. Stop S02, run the notebook, and save both printed results. Expect
   status `PASS`, or `REVIEW` with only `missing_late` above zero.
4. Run it again unchanged. The query ID must stay the same, the run ID must change,
   `input_rows` must be 0 and `stored_events` must not grow.
5. Run it on the six-delivery boundary source with a separate target and checkpoint:
   4 valid deliveries must become 3 unique events.

Changing the state key or the delay requires a new checkpoint version and controlled
replay. Replay into the same table is safe because of the merge.

## Local verification

```bash
pip install -r requirements.txt -r requirements-spark-test.txt
python -m pytest -q tests/test_silver_events.py tests/test_reconciliation.py
```

Needs Java 17 or 21 and Maven Central access on first run; the tests are skipped if
PySpark is absent. They cover duplicates within and across batches, restart,
late-event omission and repair, replay from a new checkpoint, a crash between the
merge and the checkpoint commit, mutation rejection, and unreadable rows. Reconciliation
tests cover both sides of the exact boundary, four arrival orders that converge after
repair, and each failure status.
