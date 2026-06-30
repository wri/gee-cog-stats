# Dev log

Chronological record of one-off operational actions and decisions that aren't
captured by the code or git history. Newest first.

## 2026-06-30 — Backfilled publisher_id on the legacy landandcarbon table

When multi-publisher support landed, the BigQuery merge key became
`(publisher_id, Start, End, Dataset)`. The script adds the `publisher_id`
column to a pre-existing table via `ALTER TABLE ... ADD COLUMN`
but does **not** backfill it, so rows that predated the column stayed `NULL`.
A `NULL` publisher never matches the merge key, so the next run would have
re-inserted the entire history as duplicates (and the old rows would be
invisible to any `WHERE publisher_id = ...` query).

The only affected table is the original single-publisher
`landandcarbon.gee_cog_stats.30_day_active_users`. Backfilled it once by hand:

```sql
ALTER TABLE `landandcarbon.gee_cog_stats.30_day_active_users`
  ADD COLUMN IF NOT EXISTS publisher_id STRING;

UPDATE `landandcarbon.gee_cog_stats.30_day_active_users`
  SET publisher_id = 'landandcarbon'
  WHERE publisher_id IS NULL;
```

This is a one-time migration: every table created by the current code stamps
`publisher_id` from the start, so no future table should hit this. Only relevant
again if a table from before this change is ever reused.
