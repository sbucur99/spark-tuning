# Why is this Spark job slow, and how do we make it faster?

**Job:** 10M taxi trips joined to 265 zones on `pickup_zone_id`, then `groupBy(borough)` with count, sum(fare) and avg(distance).
**Setup:** Spark 3.5.3, `local[2]` (2 cores), driver 4g. Each experiment ran 3 times; the median is reported.
Full numbers, plans and per-stage metrics are in `results.md`. Screenshots are in `screenshots/`. Every variant returns the same counts and sums, so no speedup changes the answer.

## 1. Reading the Spark UI (baseline: sort-merge join, 200 partitions, AQE off), 6.72 s

| Stage | Tasks | What it does | Key metric |
|---|---|---|---|
| zones scan | 2 | read 265 zones, shuffle them by `zone_id` | tiny |
| trips scan | 2 | read 10M trips (42 MB parquet), shuffle them by `pickup_zone_id` | **131.7 MB shuffle write, ~2.1 s per task** |
| join + partial agg | 200 | sort-merge join, pre-aggregate by borough | 131.7 MB shuffle read; median task 25 ms, max 99 ms |
| final agg | 200 | combine the 6 borough totals | almost empty tasks |

What the UI shows (`01_jobs`, `02_stages`, `04_e1_baseline_plan`):
- **The `Exchange` boxes are the cost.** Shuffling 10M rows means writing and reading 132 MB, about 3× the input size, because shuffle data is uncompressed rows.
- **The trips scan has only 2 tasks** because the input is 2 parquet files. That's fine on 2 cores, but on a 100-core cluster 98 cores would sit idle. Fix: more or smaller input files, or `spark.sql.files.maxPartitionBytes`.
- **200 shuffle partitions is too many here.** The median join task reads 0.46 MB and runs 25 ms, and the final stage runs 200 tasks for 6 rows. Most of the time goes to scheduling overhead, not work.

## 2. Sort-merge join vs broadcast join

| Join | Median s | Speedup |
|---|---|---|
| Sort-merge (broadcast disabled) | 6.34 | 1.00× |
| **Broadcast (`F.broadcast(zones)`)** | **1.94** | **3.3×** |

- **Sort-merge plan:** `Exchange hashpartitioning` on **both** sides → `Sort` → `SortMergeJoin`. All 10M trips are shuffled and sorted.
- **Broadcast plan:** `BroadcastExchange` of the 265 zones → `BroadcastHashJoin`. **The trips side is never shuffled** (shuffle write 0 MB in the stage table). Each task joins its rows against an in-memory hash map.
- **Rule:** broadcast when one side fits easily in executor memory. The default auto-threshold is 10 MB (`spark.sql.autoBroadcastJoinThreshold`). Sort-merge is for large-to-large joins.

## 3. Shuffle partitions and AQE

| Setting | Tasks per stage | Median s | vs 200 |
|---|---|---|---|
| shuffle.partitions = 8, AQE off | 2 / 2 / 8 / 8 | 4.94 | 1.19× |
| shuffle.partitions = 200, AQE off | 2 / 2 / 200 / 200 | 5.87 | 1.00× |
| shuffle.partitions = 2000, AQE off | 2 / 2 / 2000 / 2000 | **21.16** | 0.28× |
| shuffle.partitions = 200, **AQE on** | 2 / 2 / **18 / 1** | **4.04** | **1.45×** |
| shuffle.partitions = 2000, **AQE on** | 2 / 2 / **16 / 1** | 4.98 | 1.18× |

- **Too many partitions is expensive:** 2000 partitions made 4,000 tiny tasks and ran 3.6× slower than 200.
- **AQE coalescing removes the guesswork.** After the shuffle, AQE measures the real partition sizes and merges small ones: 200 became 18, and the final stage became 1 task (`AQEShuffleRead coalesced` in the plan). Even the bad 2000 setting dropped to 16 tasks and ran close to the best time.
- **Rule:** aim for roughly 100–200 MB per shuffle partition and at least as many tasks as cores. Or set partitions high and let AQE coalesce (on by default since Spark 3.2).

## 4. Skewed key: 40% of trips start in zone 132 (JFK)

| Fix | Median s | Join-stage tasks | Task median / max | Shuffle read median / max |
|---|---|---|---|---|
| None (SMJ, AQE off) | 5.11 | 200 | 10 ms / **1,451 ms** | 0.28 MB / **49.6 MB** |
| **AQE skew join** | **3.56** | 13 | 145 ms / 754 ms | 7.8 MB / 24.8 MB |
| Salting (16 salts) | 7.13 | 200 | 26 ms / 262 ms | 0.49 MB / 6.3 MB |
| Broadcast join | 1.35 | none (no shuffle) | n/a | n/a |

**How to spot it in the UI** (`06_e4_skewed_stage_tasks`): in the join stage's Summary Metrics, the max task takes **145× longer than the median** (1 s vs 10 ms) and reads **177× more data** (47.3 MiB / 4.04M records vs 272 KiB). One task does 40% of the join work while the other 199 finish almost immediately.

**Fixes:**
- **AQE skew join** (`spark.sql.adaptive.skewJoin.enabled`): the plan shows `SortMergeJoin(skew=true)` and `AQEShuffleRead coalesced and skewed` (`07_e4_aqe_skew_plan`). The UI reports *skewed partitions: 1, splits: 2*: the hot partition was cut in half and the matching zone rows were duplicated to both halves, so the largest task fell from 49.6 MB to 24.8 MB. It's only 2 splits because AQE can split only at map-output boundaries, and there were only 2 map tasks. With more input files it splits finer. I lowered the thresholds to 8 MB for this laptop-sized data; the production defaults are 256 MB.
- **Salting:** add a random `salt` 0–15 to every trip, copy each zone row 16 times (one per salt), and join on `(zone_id, salt)`. The hot key spreads over 16 partitions, and the max task read dropped from 49.6 MB to 6.3 MB, the most even result. It ran **slower** here, though: it adds work (16× zone rows, 13% more shuffle data), and on 2 cores a straggler can waste at most one core. On a real cluster where the straggler holds up hundreds of idle cores, salting pays off.
- **Broadcast:** when the other side is small, as here, the best fix is to avoid the shuffle entirely, and skew then doesn't matter (1.35 s).

## Before / after summary

| Problem | Before | After | Change |
|---|---|---|---|
| Shuffle join on a 265-row table | 6.34 s (SMJ) | 1.94 s (broadcast) | 3.3× faster |
| Default 200 partitions, tiny tasks | 5.87 s | 4.04 s (AQE coalesce) | 1.45× faster |
| Wrong partition count (2000) | 21.16 s | 4.98 s (AQE coalesce) | 4.2× faster |
| Skewed key | 5.11 s, max task 145× median | 3.56 s (AQE skew join) / 1.35 s (broadcast) | 1.4× / 3.8× faster |

**Caveat:** absolute times are from a 2-core sandbox and will differ on your machine. The relative effects and the UI patterns are what carry over. On a multi-node cluster, skew and partition sizing matter even more, because idle cores waiting on stragglers multiply.
