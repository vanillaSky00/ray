# Ray Data bug-hunt log

Notes only: one section per daily run. Focus component, files/functions
reviewed, confirmed bugs (with fork branch), unconfirmed suspicions, and
ruled-out false positives. Upstream links live in the daily report, not here.

Already handled (skip): fix/issue-64574-deployment-eq-non-deployment,
fix/issue-68385-zip-pandas-index, fix/issue-68885-xgboost-resume-checkpoint,
fix/data-agg-uint64-above-int64-combine, fix/data-block-numpy-timedelta-coarse-units,
fix/data-block-numpy-datetime-unit-multiple,
fix/data-topn-select-k-unsupported-key-types,
fix/data-agg-distinct-null-typed-column,
issue 42491 (patch delivered 2026-12-13).

## 2026-12-30

Upstream base: 81b15752 (master). Wheel: ray 2.61.0 (PyPI), pyarrow 27.0.0,
pandas 3.1.2; linked python/ray/{data,tests,_common} from master
(_common needed: master's context.py imports env_tuple).

### Focus

Global aggregate fast paths and the aggregate combine they feed:
DSv2 Parquet footer-answered count()/min()/max() (with and without filters),
plus the Python-engine global aggregation combine. Reason: roadmap items
"landing DataSourceV2" and predicate/projection pushdown; 45-day churn is
highest in _internal/datasource_v2/formats (parquet footer_reader,
row_group_match_counts, parquet_file_reader) and arrow_aggregation/aggregate.
Plan: stay on this focus 2-4 more days.

### Reviewed

- _internal/logical/rules/pushdown_min_max_files.py (_rewrite, rule deps)
- datasource_v2/formats/parquet/parquet_scanner.py (push_min_max,
  _has_exact_statistics, push_filters)
- datasource_v2/formats/parquet/parquet_file_reader.py (_min_max_nulls_from_stats,
  _answer_min_max, _fully_matched_row_groups, _split_answered,
  _rows_from_footer, read)
- datasource_v2/formats/parquet/row_group_match_counts.py (whole file)
- datasource_v2/formats/parquet/footer_reader.py (row-group classification:
  fully_by_idx, _rg_can_fully_match, count_matching_rows wiring)
- datasource_v2/common/column_statistics.py
- _internal/table_block.py (_aggregate, _combine_aggregated_blocks,
  _combine_column); aggregate.py (Min/Max/Sum/AbsMax, _fold_accumulator_column)
- tensor_extensions/arrow.py (convert_to_pyarrow_array fallback,
  _infer_pyarrow_type)

Oracles used: footer fast path vs identity map_batches (blocks pushdown);
fuzz1 = 135 random filter/agg cases (int/float NaN/date/ts/bool/string,
hive), 0 mismatches; fuzz2 = 80 cases with schema evolution, empty/all-null
row groups, stats off, include_paths, select_columns: 1 mismatch (ruled out
below). Type matrix for min/max pushdown: date32/date64/time32/time64/ts
s,ms,ns,tz,v1.0/uint32/int8/float NaN/-0.0/±inf/bool/all-null: all equal.

### Confirmed bugs

- FIXED: branch fix/data-agg-uint64-above-int64-combine. Global
  min()/max()/sum()/AbsMax on uint64 with a partial result > 2**63-1 raise
  ArrowNotImplementedError (accumulator column pickled, then Arrow kernel).
  Fix: TableBlockAccessor._combine_column folds pickled-object accumulator
  columns with combine().
- CONFIRMED, NOT FIXED: Python-engine keyed aggregation (e.g. Max + Unique)
  with a uint64 group key > 2**63-1 fails with "Sorting not supported for type
  extension<arrow_pickled_object>" in concat_and_sort; key rebuilt from Python
  ints in _aggregate. Needs a design choice (carry typed key columns through
  _aggregate/_combine_aggregated_blocks).

### Unconfirmed suspicions (next run)

- from_items/map rows with Python ints in [2**63, 2**64) become pickled objects
  rather than uint64 (numpy/pandas infer uint64); int64+uint64 promotion then
  overflows, so a fix there is a design decision, not a bug fix.
- Footer min/max for INT32-stored date64/time32[s] when ARROW:schema restores
  the original type: pyarrow 27 reads them back as date32/time32[ms], so not
  reachable today; re-check if pyarrow starts restoring them.
- Not fuzzed yet: Iceberg/Delta manifest-bound min/max (needs local catalog),
  decimal and string min/max (pushdown declines them), dictionary_columns.

### Ruled out

- duration min/max fails: pyarrow has no min_max kernel for duration (upstream
  limitation, same error without Ray pushdown).
- aggregate on a nonexistent column returns None when pruning leaves no rows,
  but raises otherwise: general "validation only on non-empty blocks"
  behavior (limit(0).max("nope") also returns None), not pushdown-specific.
- footer-answered partition rows under limit(): limit honored (select p,
  limit 3/150, filter+limit all correct).
- hive string partition compared to int literal errors on both paths
  (partition values are strings): consistent, user-side typing.
- int64 sum overflow wraps: matches numpy/pandas semantics.

## 2026-12-31

Upstream base: 0ecc3beeb1 (master; no python/ray/data change since 81b15752).
Wheel: ray 2.61.0 (PyPI), pyarrow 27.0.0, pandas 3.1.2, numpy 2.6.0; linked
python/ray/{data,tests,_common} from master. Test-only installs pinned to CI
versions: deltalake 1.5.0, pyiceberg 0.11.0, polars 1.40.0.

### Focus

Day 2 of the DSv2 focus, moved to the formats that became the default most
recently: Delta (V2 default 12-18) and Iceberg (V2 default 12-17, manifest
min/max and snapshot count), then CSV/JSONL byte-range chunking (V1 fallback
removed 12-10). Oracles: V2 pushdown vs identity map_batches (blocks
pushdown), V2 vs deltalake/pyiceberg direct reads, V1 vs V2, split vs whole
file (RAY_DATA_LINE_CHUNK_BYTES 1..400), join partition invariance
(num_partitions=1 single block vs many blocks/partitions).

### Reviewed

- datasource_v2/formats/delta: delta_datasource_v2.py (open_delta_table,
  DeltaDatasourceV2 init/columns/projection), delta_file_indexer.py (whole
  file), delta_file_pruning.py (whole file), delta_partition_filters.py (whole
  file), delta_scanner.py (DeltaFileReader.read/read_metadata/
  _get_partition_values)
- datasource_v2/formats/iceberg: iceberg_datasource_v2.py (_snapshot_row_count),
  iceberg_scanner.py (exact_row_count, push_min_max, push_filters,
  create_reader), iceberg_file_reader.py (read, _answer_from_bounds,
  _min_max_nulls_from_bounds, _live_rows_from_deletes), iceberg_filter_pushdown.py
  (whole file)
- datasource_v2/formats/csv: csv_datasource_v2.py (_can_split_files),
  csv_file_reader.py (whole file); common/line_chunking.py (header);
  formats/json/json_datasource_v2.py (indexer, sample)
- parquet_file_reader.py _iter_fragment_tables (partition/min-max branch)
- execution/operators/join.py (_make_join_reduce_fn, _join_tables_iter)
- tensor_extensions/arrow.py (_convert_to_pyarrow_native_array,
  _infer_pyarrow_type fast path, timestamp coercion)
- planner/plan_expression/expression_evaluator.py (arithmetic ops)

Fuzz totals: Delta 10 cases x 4 preds (filter/count/min/max/limit/select +
full compare with deltalake): only -0.0 vs 0.0 sign diffs; targeted Delta
(schema evolution, 16 special partition values, time travel): all equal.
Iceberg 16 cases + targeted (int->long/float->double promotion, rename +
time travel, partition evolution + CoW delete, add_files): all equal.
CSV split 65 files x 3 chunk sizes, JSONL 25 files x 6 reads: all equal.

### Confirmed bugs

- FIXED: branch fix/data-block-numpy-timedelta-coarse-units. A NumPy batch
  column of timedelta64[W/D/h/m] (np.diff of datetime64[D]) became a pickled
  object column (Arrow durations have no such unit); filter fails and the
  written Parquet is refused on read. pandas batch gives duration[s].
  Fix maps units like the existing datetime64 coercion; follow-up commits keep
  empty arrays as durations (found by an independent review) and keep the
  scale of unit multiples (timedelta64[10s]).
- FIXED: branch fix/data-block-numpy-datetime-unit-multiple. datetime64 arrays
  with a unit multiple of an Arrow unit (datetime64[10s]) skipped the cast in
  _coerce_np_datetime_to_pa_timestamp_precision (unit-only compare), so values
  were read as seconds: 2024-01-01 became 1975-05-27, silently. Plain and
  tensor columns.
- CONFIRMED, NOT FIXED: full_outer join with right_on (different key names)
  returns 0 rows when a reduce partition gets its right side from 2+ blocks,
  under polars 1.38-1.41 (CI pins 1.40.0); correct with 1.36/1.37 and 2.x.
  Polars' streaming merge join panics ("rk_right" not found); collect_batches
  swallows the panic and yields no batches, and _join_tables_iter treats that
  as an empty join. Fix needs a decision (polars floor/bump via
  ray-dependencies, or collect() that raises, or key-rename workaround).

### Collided with others

- Non-ASCII operator names (filter(expr=col("s") == "é")) crash the pipeline
  via UnicodeEncodeError in Metric.record: issue 67230 / PR 67311 (open),
  dataset-name variant issue 68525 / PR 68589.

### Unconfirmed suspicions (next run)

- Arrow-block // and % with an infinite operand differ from Python/pandas
  blocks (inf // 3 -> inf vs nan; 111 % inf -> nan vs 111.0); niche, check
  whether maintainers care (docstring claims Python semantics).
- Rows path: np.datetime64/np.timedelta64 scalars with coarse units in
  from_items/map rows become pickled objects (same for datetime64); 1-D
  ndarrays are fine after the fix. Possibly a separate, larger change.
- V1 Delta reader returned NaN rows for a `<=` float filter in one fuzz case
  (seed 1); V1 is deprecated, not minimized.
- Big-endian datetime64/timedelta64 1-D arrays fail with "Byte-swapped
  arrays not supported" and fall back to pickled objects (PR 69418 covers
  tensors only).
- Not covered: Iceberg position-delete/deletion-vector count path (pyiceberg
  can't write merge-on-read deletes), JSON lines=True pandas per-chunk dtypes.

### Ruled out

- groupby on float keys: 0.0/-0.0 and different NaN payloads form separate
  groups across blocks; matches pyarrow group_by (Arrow semantics).
- Delta/Parquet footer min/max returning 0.0 for -0.0: equal values.
- uint8*uint8 / uint8-uint8 wrap in expressions: numpy/pandas do the same.
- int64 % float32 precision on Arrow blocks: Arrow promotes to float32.
- join key int64 vs float64 (pandas NaN-ints) SchemaError: user-side types.

### Next

Iceberg/Delta are solid; next high-density file: _internal/arrow_ops/
transform_pyarrow.py (schema unification/concat: struct, list<null>, tensor,
dictionary) and join.py null/suffix paths with the partition-invariance fuzzer.

## 2027-01-01

Upstream base: da026405f0 (master; python/ray/data changes since 0ecc3beeb1:
sort boundary sampling, actor-only cut). Wheel: ray 2.61.0 (PyPI), pyarrow
27.0.0, pandas 3.1.2, numpy 2.6.0; linked python/ray/{data,tests,_common}
from master. Test-only install: polars 1.40.0 (CI pin). Extra venvs with
pyarrow 23.0.0/24.0.0/25.0.0/26.0.1 for pure-pyarrow bisecting.

### Focus

transform_pyarrow.py (6-month fix count 9, 4 changes in 45 days) concat and
schema unification: list<null>, large_list, tensor, struct-in-list; then
join.py payload types; then the Top-N path (arrow_block.top_n, new since
2026-11-13 and on by default), reached from an old suspicion (rows path
np.datetime64 scalars -> pickled column -> sort().take() hung).

### Reviewed

- transform_pyarrow.py: _reconcile_diverging_fields, _reconcile_field,
  unify_schemas, _concatenate_chunked_arrays, _backfill_missing_fields,
  _align_struct_fields, _concat_cols_with_null_list, _concat_cols_with_
  extension_tensor_types/_object_types, _concat_cols_via_concat_tables,
  concat, _concat_mismatched_blocks, to_numpy, combine_chunked_array,
  _try_combine_chunks_safe (hash_partition skipped: 6 open PRs on it)
- execution/operators/join.py: _resolve_join_input_schema,
  _conform_join_input, _make_join_reduce_fn, _join_tables_iter,
  _resolve_deferred_column_collisions, _suffix_join_columns, _preprocess,
  _postprocess, _should_index_side, _is_pa_join_not_supported
- tensor_extensions/arrow.py: convert_to_pyarrow_array,
  _convert_to_pyarrow_native_array, _infer_pyarrow_type,
  _try_infer_pa_timestamp_type (rows path)
- arrow_block.py: ArrowBlockAccessor.top_n; top_n_operator.py
  _final_top_n_task/_merge_top_n_blocks; logical/rules/top_n_rewrite.py

Oracles: Ray concat vs pa.concat_tables(promote_options) and vs Ray without
the list<null> block; sort().take_all() vs sort().take(n); select_k_unstable
vs sort_indices on pyarrow 23-27.

### Confirmed bugs

- FIXED: branch fix/data-topn-select-k-unsupported-key-types.
  ds.sort(key).limit(n)/take(n) hangs forever when the key is struct, list,
  dictionary (Arrow block), float16 or any extension type (Ray pickled
  objects, tensors, arrow.uuid/json): pac.select_k_unstable segfaults since
  pyarrow 25.0.0 (23/24 raised ArrowNotImplementedError, which top_n
  catches); the worker dies and the task is retried forever. Full sort
  returns rows (struct) or a clean error. Fix: call select_k only for key
  types it supports, else the existing sort_and_take.
- CONFIRMED, NOT FIXED: list<null> block + tensor block for one column
  (map() returning [] for some rows and ndarrays for others, landing in
  different blocks) -> repartition/iter_batches crash with AssertionError in
  _concatenate_chunked_arrays. Needs a semantics decision ([] -> null tensor
  vs zero-length variable-shaped tensor). PR 68760 does not cover it.

### Collided with others

- list<null> + list<int32> + list<int64> (promote_types=True) RuntimeError
  "Types mismatch", and list<null> + large_list turning [] into None:
  issue 68759 (open) / PR 68760 (same root cause in
  _concat_cols_with_null_list; its diff also handles large_list).

### Unconfirmed suspicions (next run)

- Rows path: from_items/map rows with np.datetime64("2024-01-01") (unit D),
  datetime64[M/W/h/m] or timedelta64[D/h/m] scalars become pickled objects
  (pyarrow can't build arrays from such scalars; Ray falls back with a
  warning), while map_batches gives timestamp[s]. Fallback is designed;
  ask whether converting scalar lists to ndarrays is wanted.
- pyarrow 25+ select_k_unstable segfault itself is an Arrow bug; no Arrow
  issue found (searched once).
- join payload types change through Polars (timestamp[s]->ms, string->
  large_string, decimal precision, fixed_size_binary->large_binary);
  plan-time schema agrees by construction. Not fuzzed: month_day_nano
  interval / dictionary<int, int> payload (Polars may reject them).
- Struct columns over 2 GiB in _try_combine_chunks_safe (struct not in the
  int32-offset list): can't test with 7 GB RAM.

### Ruled out

- list<struct<a>> vs list<struct<a,b>>: unify and concat both succeed.
- struct<list<null>> vs struct<list<int64>>: aligned correctly.
- categorical (pandas block) sort().take(): works (pandas top_n).
- select_k on bool: different row order only for ties (unstable by design).
- Older issues 54434/54921 (AssertionError on repartition): operator fusion,
  fixed in 2.48, unrelated.

### Next

Finish transform_pyarrow (hash_partition once the open PRs land), then
_internal/util.py (5 fixes) and planner/plan_expression/expression_evaluator.py
(5 fixes) with the Arrow-vs-pandas block oracle; check other pyarrow 25+
compute kernels Ray calls with a fallback on ArrowNotImplementedError
(gpu_shuffle hash_aggregate, dataset.py) for the same segfault pattern.

## 2027-01-02

Upstream base: da026405f0 (master; unchanged since the 2027-01-01 run).
Wheel: ray 2.61.0 (PyPI), pyarrow 27.0.0, pandas 3.1.2, numpy 2.6.0; linked
python/ray/{data,tests,_common} from master. Test-only installs (CI pins):
polars 1.40.0, datasketches 5.2.0. Extra venvs with pyarrow 19.0.1 and 24.0.0
for pure-pyarrow checks.

### Focus

expression_evaluator.py (5 fixes in 6 months; typed arithmetic pushdown
landed 12-03) with the Arrow-vs-pandas block oracle and the pushdown oracle;
then yesterday's lead (pyarrow kernels that crash instead of raising) as a
sweep of 37 kernels x 20 types, which led to the vectorized aggregation
engine (arrow_aggregation.py, hash_aggregate_v2.py); plus a sort fuzzer over
the three shuffle strategies (util.find_insertion_index, the 12-31 NumPy
boundary-sampling fast path).

### Reviewed

- planner/plan_expression/expression_evaluator.py: _PANDAS_EXPR_OPS_MAP,
  _recast_via_widening, _pa_add_or_concat, _pa_floor_divide, _pa_mod,
  _pa_true_divide, _pa_is_in, NativeExpressionEvaluator visit_*,
  eval_projection / _eval_projection_without_cse
- expressions.py: _typed_literal, _PyArrowExpressionVisitor
  (_visit_arithmetic, _visit_compared, visit_binary IN),
  _PyArrowConvertibilityVisitor, _eval_kernel_type
- _internal/util.py: find_insertion_index, find_partition_index,
  _OrderedNullSentinel; disk_shuffle_runtime._first_keys_before
- planner/exchange/sort_task_spec.py: sample_boundaries numeric fast path,
  _boundary_indices
- _internal/arrow_aggregation.py: distinct_spec, mean_spec/_finalize_mean,
  _is_numeric/_is_groupable
- execution/operators/hash_aggregate_v2.py: _agg_specs, _is_vectorizable,
  _supports_types, _has_null_typed_target,
  _make_vectorized_aggregating_transformer, _arrow_reduce, _python_aggregate
- stats.py: summary aggregator selection

Oracles: eval_expr on Arrow vs pandas blocks; pyarrow dataset filter vs
pc on arrays (literal narrowing: consistent on pyarrow 27); Arrow engine vs
Python engine (_aggregate_shards, 600 random cases); null-typed vs int64
all-null column for every public aggregation; sort vs single-table Arrow
sort (115 cases x 3 strategies, Arrow and pandas blocks).

### Confirmed bugs

- FIXED: branch fix/data-agg-distinct-null-typed-column. Grouped
  CountDistinct (default ignore_nulls=True) on a partition whose column is
  all null (Arrow type null) returns 1 instead of 0, and
  Unique(ignore_nulls=True) segfaults the reduce worker (WorkerCrashedError
  after retries). Also hits typed columns when one block is all null.
  Root cause: distinct_spec.supports_type accepted null; pyarrow's
  hash_count_distinct/hash_distinct mishandle null type with only_valid
  (pyarrow 19.0.1, 24.0.0, 27.0.0). Fix: reject null type so the reducer uses
  the Python engine. Ray 2.61.0 is affected too.
- CONFIRMED, NOT FIXED: int64 column compared with (or added to) a float
  literal raises ArrowInvalid "Integer value ... not in range" when any value
  is above 2**53 (filter(col("id") > 0.5)); pandas blocks work. Exact mixed
  int/float semantics need a design decision.

### Collided with others

- int64 // and % raise above 2**53 and return float64: PR 69554 (12-30).
- sort on a pandas 3 "str" key with missing values (NaN pivot) crashes the
  in-memory Shuffle V2 and pull-based sort (default disk shuffle is fine):
  PR 69366 (12-24).
- grouped Mean raises when an integer group sum is not exact in float64
  (_finalize_mean checked cast): same area as PR 66780 (integer sum/mean
  overflow); its state could not be read.

### Unconfirmed suspicions (next run)

- CountDistinct on floats across shards: Python engine merges sets
  (-0.0 == 0.0) while Arrow keeps both (4 vs 5); semantic choice.
- Python engine errors where Arrow returns values: Quantile with a null-typed
  shard next to dictionary, ZeroPercentage on date. Edge types.
- is_in with wrong-typed values: int is_in(["1"]) is True on Arrow (cast),
  False on pandas; decimal is_in([2]) raises on Arrow (PR 69636 is about
  comparisons, not is_in).

### Ruled out

- Arrow vs pandas differences for null bools (&, |, ~), is_null on NaN and
  string + null: pandas representation of nulls, not Ray logic.
- Join on a pickled-object key: pyarrow hash join segfaults, but Ray raises
  "unjoinable types" first.
- summary() gives a null-typed column only Count: by design
  (_get_fallback_aggregators).
- Kernel sweep: only select_k (fixed 01-01), hash_distinct on null (fixed
  today) and hash join on pickled ext (guarded) crash.

### Next

dataset.py (12 fixes) and read_api.py (6); in arrow_aggregation, dictionary
and float16 edge types and Python-vs-Arrow engine consistency; revisit the
Mean-above-2**53 crash once PR 66780's state is known.
