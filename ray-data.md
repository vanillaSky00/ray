# Ray Data bug-hunt log

Notes only: one section per daily run. Focus component, files/functions
reviewed, confirmed bugs (with fork branch), unconfirmed suspicions, and
ruled-out false positives. Upstream links live in the daily report, not here.

Already handled (skip): fix/issue-64574-deployment-eq-non-deployment,
fix/issue-68385-zip-pandas-index, fix/issue-68885-xgboost-resume-checkpoint,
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
