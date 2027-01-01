# Customer enrichment

Status: implemented and tested on local Spark 4.0.1 with Delta 4.0.0. **Not yet run
in Databricks.**

## Direction

`clickstream_events` + `dim_customer_current` → left join per micro-batch →
insert-only merge → `silver.clickstream_enriched`.

Code is in [`enrichment.py`](../../telehealth/streaming/enrichment.py) and the runner is
[`enrich_events.py`](../../notebooks/enrich_events.py). S04 is a separate stream with its
own checkpoint. It reads stored unique events, so a late event that is repaired into
`clickstream_events` is enriched on the next run without extra work.

## Match status

Every event is kept. `customer_match_status` says what happened:

| Status | Meaning |
|---|---|
| `matched` | The customer was in the snapshot, including deleted customers |
| `anonymous` | The event has no customer ID |
| `customer_not_found` | The event has a customer ID that the snapshot did not contain |

For a deleted customer, `customer_is_deleted` is true and the attributes are still
filled. Customer columns are empty for the other two statuses.

## Snapshot semantics

- Each micro-batch reads the dimension at one fixed table version. A snapshot published
  while the batch runs is used from the next batch.
- `customer_snapshot_id` and `customer_snapshot_at` are recorded on every row, including
  unmatched ones, where they show which snapshot was searched.
- An enriched row is never rewritten by S04. When a customer changes plan, earlier events
  keep the plan that was current when they were first enriched.
- The attributes are those observed at first processing, not those valid at `event_time`.
- `enrichment_version` identifies the join logic. Changing the logic affects new events
  only; correcting earlier rows needs a deliberate rebuild.
- If no snapshot is published, the run fails and writes nothing. Publish one and run again
  with the same checkpoint. Continuing would label every customer as not found.

Repair of `customer_not_found` rows after the customer appears is the next work item.

## What to do in Databricks

1. Complete the runs in [event deduplication](event-deduplication.md) and
   [customer snapshot](customer-snapshot.md).
2. Run `enrich_events.py` with a new checkpoint while S03 is stopped. Expect status
   `PASS`, with `matched + anonymous + customer_not_found = enriched_rows`.
3. Run it again unchanged. The query ID must stay the same and the counts must not change.
4. Publish a newer customer snapshot and run again. Existing rows must keep their
   original `customer_snapshot_id`.

`customer_not_found_rate` follows the [metric contract](../metrics.md): anonymous events
are not in the denominator.

## Local verification

```bash
pip install -r requirements.txt -r requirements-spark-test.txt
python -m pytest -q tests/test_enrichment.py
```
