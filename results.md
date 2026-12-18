# Spark tuning results
Spark 3.5.3, local[2] (2 cores), driver 4g. Trips: 10,000,000 rows (generated, taxi-shaped); zones: 265 rows. Each experiment ran 3 times; the median is reported. Generated 2026-12-18 16:58.
Correctness: every variant returns the same trip counts and the same sums (to floating-point rounding) as its baseline -> PASS

## 1. Baseline job in the Spark UI (join + groupBy)
| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |
|---|---|---|---|---|---|---|---|---|
| 31 | 2 | 0.0 | 0.0 | 0.0 | 26 | 26 | 0.00 | 0.00 |
| 32 | 2 | 42.2 | 0.0 | 131.7 | 2114 | 2114 | 0.00 | 0.00 |
| 33 | 200 | 0.0 | 131.7 | 0.0 | 25 | 99 | 0.46 | 3.16 |
| 34 | 200 | 0.0 | 0.0 | 0.0 | 2 | 12 | 0.00 | 0.00 |

## 2. Sort-merge join vs broadcast join
| experiment | settings | median s | vs baseline |
|---|---|---|---|
| E2 sort-merge join (broadcast disabled) | aqe=False, partitions=200 | 6.34 | 1.00x |
| E2 broadcast join (broadcast hint on zones) | aqe=False, partitions=200, broadcast=True | 1.94 | 3.26x |

Sort-merge join plan:
```
== Physical Plan ==
*(6) HashAggregate(keys=[borough#69], functions=[count(1), sum(fare#47), avg(distance#48)])
+- Exchange hashpartitioning(borough#69, 200), ENSURE_REQUIREMENTS, [plan_id=1079]
   +- *(5) HashAggregate(keys=[borough#69], functions=[partial_count(1), partial_sum(fare#47), partial_avg(distance#48)])
      +- *(5) Project [fare#47, distance#48, borough#69]
         +- *(5) SortMergeJoin [pickup_zone_id#45], [zone_id#68], Inner
            :- *(2) Sort [pickup_zone_id#45 ASC NULLS FIRST], false, 0
            :  +- Exchange hashpartitioning(pickup_zone_id#45, 200), ENSURE_REQUIREMENTS, [plan_id=1061]
            :     +- *(1) Filter isnotnull(pickup_zone_id#45)
            :        +- *(1) ColumnarToRow
            :           +- FileScan parquet [pickup_zone_id#45,fare#47,distance#48] Batched: true, DataFilters: [isnotnull(pickup_zone_id#45)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/trips], PartitionFilters: [], PushedFilters: [IsNotNull(pickup_zone_id)], ReadSchema: struct<pickup_zone_id:int,fare:double,distance:double>
            +- *(4) Sort [zone_id#68 ASC NULLS FIRST], false, 0
               +- Exchange hashpartitioning(zone_id#68, 200), ENSURE_REQUIREMENTS, [plan_id=1070]
                  +- *(3) Filter isnotnull(zone_id#68)
                     +- *(3) ColumnarToRow
                        +- FileScan parquet [zone_id#68,borough#69] Batched: true, DataFilters: [isnotnull(zone_id#68)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/zones], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
```
| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |
|---|---|---|---|---|---|---|---|---|
| 43 | 2 | 0.0 | 0.0 | 0.0 | 37 | 37 | 0.00 | 0.00 |
| 44 | 2 | 42.2 | 0.0 | 131.7 | 1729 | 1729 | 0.00 | 0.00 |
| 45 | 200 | 0.0 | 131.7 | 0.0 | 21 | 78 | 0.46 | 3.16 |
| 46 | 200 | 0.0 | 0.0 | 0.0 | 1 | 44 | 0.00 | 0.00 |

Broadcast join plan:
```
== Physical Plan ==
*(3) HashAggregate(keys=[borough#69], functions=[count(1), sum(fare#47), avg(distance#48)])
+- Exchange hashpartitioning(borough#69, 200), ENSURE_REQUIREMENTS, [plan_id=1362]
   +- *(2) HashAggregate(keys=[borough#69], functions=[partial_count(1), partial_sum(fare#47), partial_avg(distance#48)])
      +- *(2) Project [fare#47, distance#48, borough#69]
         +- *(2) BroadcastHashJoin [pickup_zone_id#45], [zone_id#68], Inner, BuildRight, false
            :- *(2) Filter isnotnull(pickup_zone_id#45)
            :  +- *(2) ColumnarToRow
            :     +- FileScan parquet [pickup_zone_id#45,fare#47,distance#48] Batched: true, DataFilters: [isnotnull(pickup_zone_id#45)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/trips], PartitionFilters: [], PushedFilters: [IsNotNull(pickup_zone_id)], ReadSchema: struct<pickup_zone_id:int,fare:double,distance:double>
            +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=1356]
               +- *(1) Filter isnotnull(zone_id#68)
                  +- *(1) ColumnarToRow
                     +- FileScan parquet [zone_id#68,borough#69] Batched: true, DataFilters: [isnotnull(zone_id#68)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/zones], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
```
| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |
|---|---|---|---|---|---|---|---|---|
| 53 | 2 | 0.0 | 0.0 | 0.0 | 9 | 9 | 0.00 | 0.00 |
| 54 | 2 | 42.2 | 0.0 | 0.0 | 762 | 762 | 0.00 | 0.00 |
| 55 | 200 | 0.0 | 0.0 | 0.0 | 1 | 15 | 0.00 | 0.00 |

## 3. spark.sql.shuffle.partitions and AQE coalescing
| experiment | settings | median s | vs baseline |
|---|---|---|---|
| E3 shuffle.partitions=8, AQE off | aqe=False, partitions=8 | 4.94 | 1.19x |
| E3 shuffle.partitions=200, AQE off | aqe=False, partitions=200 | 5.87 | 1.00x |
| E3 shuffle.partitions=2000, AQE off | aqe=False, partitions=2000 | 21.16 | 0.28x |
| E3 shuffle.partitions=200, AQE on (coalesce) | aqe=True, partitions=200 | 4.04 | 1.46x |
| E3 shuffle.partitions=2000, AQE on (coalesce) | aqe=True, partitions=2000 | 4.98 | 1.18x |

Tasks per stage:
| experiment | tasks per stage |
|---|---|
| E3 shuffle.partitions=8, AQE off | 2 / 2 / 8 / 8 |
| E3 shuffle.partitions=200, AQE off | 2 / 2 / 200 / 200 |
| E3 shuffle.partitions=2000, AQE off | 2 / 2 / 2000 / 2000 |
| E3 shuffle.partitions=200, AQE on (coalesce) | 2 / 2 / 18 / 1 |
| E3 shuffle.partitions=2000, AQE on (coalesce) | 2 / 2 / 16 / 1 |

AQE final plan (2000 partitions requested):
```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   *(6) HashAggregate(keys=[borough#69], functions=[count(1), sum(fare#47), avg(distance#48)])
   +- AQEShuffleRead coalesced
      +- ShuffleQueryStage 2
         +- Exchange hashpartitioning(borough#69, 2000), ENSURE_REQUIREMENTS, [plan_id=3719]
            +- *(5) HashAggregate(keys=[borough#69], functions=[partial_count(1), partial_sum(fare#47), partial_avg(distance#48)])
               +- *(5) Project [fare#47, distance#48, borough#69]
                  +- *(5) SortMergeJoin [pickup_zone_id#45], [zone_id#68], Inner
                     :- *(3) Sort [pickup_zone_id#45 ASC NULLS FIRST], false, 0
                     :  +- AQEShuffleRead coalesced
                     :     +- ShuffleQueryStage 0
                     :        +- Exchange hashpartitioning(pickup_zone_id#45, 2000), ENSURE_REQUIREMENTS, [plan_id=3609]
                     :           +- *(1) Filter isnotnull(pickup_zone_id#45)
                     :              +- *(1) ColumnarToRow
                     :                 +- FileScan parquet [pickup_zone_id#45,fare#47,distance#48] Batched: true, DataFilters: [isnotnull(pickup_zone_id#45)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/trips], PartitionFilters: [], PushedFilters: [IsNotNull(pickup_zone_id)], ReadSchema: struct<pickup_zone_id:int,fare:double,distance:double>
                     +- *(4) Sort [zone_id#68 ASC NULLS FIRST], false, 0
                        +- AQEShuffleRead coalesced
                           +- ShuffleQueryStage 1
                              +- Exchange hashpartitioning(zone_id#68, 2000), ENSURE_REQUIREMENTS, [plan_id=3626]
                                 +- *(2) Filter isnotnull(zone_id#68)
                                    +- *(2) ColumnarToRow
                                       +- FileScan parquet [zone_id#68,borough#69] Batched: true, DataFilters: [isnotnull(zone_id#68)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/zones], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
+- == Initial Plan ==
   HashAggregate(keys=[borough#69], functions=[count(1), sum(fare#47), avg(distance#48)])
   +- Exchange hashpartitioning(borough#69, 2000), ENSURE_REQUIREMENTS, [plan_id=3578]
      +- HashAggregate(keys=[borough#69], functions=[partial_count(1), partial_sum(fare#47), partial_avg(distance#48)])
         +- Project [fare#47, distance#48, borough#69]
            +- SortMergeJoin [pickup_zone_id#45], [zone_id#68], Inner
               :- Sort [pickup_zone_id#45 ASC NULLS FIRST], false, 0
               :  +- Exchange hashpartitioning(pickup_zone_id#45, 2000), ENSURE_REQUIREMENTS, [plan_id=3570]
               :     +- Filter isnotnull(pickup_zone_id#45)
               :        +- FileScan parquet [pickup_zone_id#45,fare#47,distance#48] Batched: true, DataFilters: [isnotnull(pickup_zone_id#45)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/trips], PartitionFilters: [], PushedFilters: [IsNotNull(pickup_zone_id)], ReadSchema: struct<pickup_zone_id:int,fare:double,distance:double>
               +- Sort [zone_id#68 ASC NULLS FIRST], false, 0
                  +- Exchange hashpartitioning(zone_id#68, 2000), ENSURE_REQUIREMENTS, [plan_id=3571]
                     +- Filter isnotnull(zone_id#68)
                        +- FileScan parquet [zone_id#68,borough#69] Batched: true, DataFilters: [isnotnull(zone_id#68)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/zones], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
```

## 4. Skewed key and fixes
| experiment | settings | median s | vs baseline |
|---|---|---|---|
| E4 skewed key, SMJ, AQE off | aqe=False, partitions=200 | 5.11 | 1.00x |
| E4 skewed key, SMJ, AQE skew join on | aqe=True, partitions=200, skew_join=True | 3.56 | 1.43x |
| E4 skewed key, salted join (16 salts), AQE off | aqe=False, partitions=200 | 7.13 | 0.72x |
| E4 skewed key, broadcast join | aqe=False, partitions=200, broadcast=True | 1.35 | 3.79x |

**E4 skewed key, SMJ, AQE off**
| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |
|---|---|---|---|---|---|---|---|---|
| 154 | 2 | 41.8 | 0.0 | 128.1 | 1972 | 1972 | 0.00 | 0.00 |
| 155 | 2 | 0.0 | 0.0 | 0.0 | 12 | 12 | 0.00 | 0.00 |
| 156 | 200 | 0.0 | 128.1 | 0.0 | 10 | 1451 | 0.28 | 49.60 |
| 157 | 200 | 0.0 | 0.0 | 0.0 | 1 | 4 | 0.00 | 0.00 |

**E4 skewed key, SMJ, AQE skew join on**
| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |
|---|---|---|---|---|---|---|---|---|
| 176 | 2 | 41.8 | 0.0 | 128.1 | 1845 | 1845 | 0.00 | 0.00 |
| 177 | 2 | 0.0 | 0.0 | 0.0 | 21 | 21 | 0.00 | 0.00 |
| 180 | 13 | 0.0 | 128.1 | 0.0 | 145 | 754 | 7.77 | 24.81 |
| 184 | 1 | 0.0 | 0.0 | 0.0 | 2 | 2 | 0.01 | 0.01 |

**E4 skewed key, salted join (16 salts), AQE off**
| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |
|---|---|---|---|---|---|---|---|---|
| 193 | 2 | 41.6 | 0.0 | 145.3 | 2465 | 2465 | 0.00 | 0.00 |
| 194 | 4 | 0.0 | 0.0 | 0.1 | 52 | 71 | 0.00 | 0.00 |
| 195 | 200 | 0.0 | 145.4 | 0.1 | 26 | 262 | 0.49 | 6.33 |
| 196 | 200 | 0.0 | 0.1 | 0.0 | 1 | 13 | 0.00 | 0.02 |

**E4 skewed key, broadcast join**
| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |
|---|---|---|---|---|---|---|---|---|
| 203 | 2 | 0.0 | 0.0 | 0.0 | 10 | 10 | 0.00 | 0.00 |
| 204 | 2 | 41.8 | 0.0 | 0.0 | 736 | 736 | 0.00 | 0.00 |
| 205 | 200 | 0.0 | 0.0 | 0.0 | 1 | 32 | 0.00 | 0.00 |

AQE skew-join final plan:
```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   *(6) HashAggregate(keys=[borough#69], functions=[count(1), sum(fare#59), avg(distance#60)])
   +- AQEShuffleRead coalesced
      +- ShuffleQueryStage 2
         +- Exchange hashpartitioning(borough#69, 200), ENSURE_REQUIREMENTS, [plan_id=4817]
            +- *(5) HashAggregate(keys=[borough#69], functions=[partial_count(1), partial_sum(fare#59), partial_avg(distance#60)])
               +- *(5) Project [fare#59, distance#60, borough#69]
                  +- *(5) SortMergeJoin(skew=true) [pickup_zone_id#57], [zone_id#68], Inner
                     :- *(3) Sort [pickup_zone_id#57 ASC NULLS FIRST], false, 0
                     :  +- AQEShuffleRead coalesced and skewed
                     :     +- ShuffleQueryStage 0
                     :        +- Exchange hashpartitioning(pickup_zone_id#57, 200), ENSURE_REQUIREMENTS, [plan_id=4675]
                     :           +- *(1) Filter isnotnull(pickup_zone_id#57)
                     :              +- *(1) ColumnarToRow
                     :                 +- FileScan parquet [pickup_zone_id#57,fare#59,distance#60] Batched: true, DataFilters: [isnotnull(pickup_zone_id#57)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/trips_skewed], PartitionFilters: [], PushedFilters: [IsNotNull(pickup_zone_id)], ReadSchema: struct<pickup_zone_id:int,fare:double,distance:double>
                     +- *(4) Sort [zone_id#68 ASC NULLS FIRST], false, 0
                        +- AQEShuffleRead coalesced
                           +- ShuffleQueryStage 1
                              +- Exchange hashpartitioning(zone_id#68, 200), ENSURE_REQUIREMENTS, [plan_id=4692]
                                 +- *(2) Filter isnotnull(zone_id#68)
                                    +- *(2) ColumnarToRow
                                       +- FileScan parquet [zone_id#68,borough#69] Batched: true, DataFilters: [isnotnull(zone_id#68)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/zones], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
+- == Initial Plan ==
   HashAggregate(keys=[borough#69], functions=[count(1), sum(fare#59), avg(distance#60)])
   +- Exchange hashpartitioning(borough#69, 200), ENSURE_REQUIREMENTS, [plan_id=4644]
      +- HashAggregate(keys=[borough#69], functions=[partial_count(1), partial_sum(fare#59), partial_avg(distance#60)])
         +- Project [fare#59, distance#60, borough#69]
            +- SortMergeJoin [pickup_zone_id#57], [zone_id#68], Inner
               :- Sort [pickup_zone_id#57 ASC NULLS FIRST], false, 0
               :  +- Exchange hashpartitioning(pickup_zone_id#57, 200), ENSURE_REQUIREMENTS, [plan_id=4636]
               :     +- Filter isnotnull(pickup_zone_id#57)
               :        +- FileScan parquet [pickup_zone_id#57,fare#59,distance#60] Batched: true, DataFilters: [isnotnull(pickup_zone_id#57)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/trips_skewed], PartitionFilters: [], PushedFilters: [IsNotNull(pickup_zone_id)], ReadSchema: struct<pickup_zone_id:int,fare:double,distance:double>
               +- Sort [zone_id#68 ASC NULLS FIRST], false, 0
                  +- Exchange hashpartitioning(zone_id#68, 200), ENSURE_REQUIREMENTS, [plan_id=4637]
                     +- Filter isnotnull(zone_id#68)
                        +- FileScan parquet [zone_id#68,borough#69] Batched: true, DataFilters: [isnotnull(zone_id#68)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/zones], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
```

Salted join plan:
```
== Physical Plan ==
*(7) HashAggregate(keys=[borough#69], functions=[count(1), sum(fare#59), avg(distance#60)])
+- Exchange hashpartitioning(borough#69, 200), ENSURE_REQUIREMENTS, [plan_id=5239]
   +- *(6) HashAggregate(keys=[borough#69], functions=[partial_count(1), partial_sum(fare#59), partial_avg(distance#60)])
      +- *(6) Project [fare#59, distance#60, borough#69]
         +- *(6) SortMergeJoin [pickup_zone_id#57, salt#1846], [zone_id#68, salt#1856], Inner
            :- *(2) Sort [pickup_zone_id#57 ASC NULLS FIRST, salt#1846 ASC NULLS FIRST], false, 0
            :  +- Exchange hashpartitioning(pickup_zone_id#57, salt#1846, 200), ENSURE_REQUIREMENTS, [plan_id=5219]
            :     +- *(1) Filter (isnotnull(pickup_zone_id#57) AND isnotnull(salt#1846))
            :        +- *(1) Project [pickup_zone_id#57, fare#59, distance#60, cast((rand(7) * 16.0) as int) AS salt#1846]
            :           +- *(1) ColumnarToRow
            :              +- FileScan parquet [pickup_zone_id#57,fare#59,distance#60] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/trips_skewed], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<pickup_zone_id:int,fare:double,distance:double>
            +- *(5) Sort [zone_id#68 ASC NULLS FIRST, salt#1856 ASC NULLS FIRST], false, 0
               +- Exchange hashpartitioning(zone_id#68, salt#1856, 200), ENSURE_REQUIREMENTS, [plan_id=5230]
                  +- CartesianProduct
                     :- *(3) Filter isnotnull(zone_id#68)
                     :  +- *(3) ColumnarToRow
                     :     +- FileScan parquet [zone_id#68,borough#69] Batched: true, DataFilters: [isnotnull(zone_id#68)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/claude/spark-tuning/data/zones], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
                     +- *(4) Project [cast(id#1854L as int) AS salt#1856]
                        +- *(4) Range (0, 16, step=1, splits=2)
```

## 5. Screenshots
![01_jobs](screenshots/01_jobs.png)
![02_stages](screenshots/02_stages.png)
![03_sql_list](screenshots/03_sql_list.png)
![04_e1_baseline_plan](screenshots/04_e1_baseline_plan.png)
![05_e2_broadcast_plan](screenshots/05_e2_broadcast_plan.png)
![06_e4_skewed_stage_tasks](screenshots/06_e4_skewed_stage_tasks.png)
![07_e4_aqe_skew_plan](screenshots/07_e4_aqe_skew_plan.png)
![08_e4_aqe_fixed_stage_tasks](screenshots/08_e4_aqe_fixed_stage_tasks.png)
