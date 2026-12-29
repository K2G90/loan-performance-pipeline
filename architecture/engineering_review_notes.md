# Engineering Review Notes

## Purpose

Track observations, assumptions, proposed improvements, and follow-up work discovered while reviewing the Loan Performance Pipeline. These are **review notes**, not a claim that the improvements have been implemented.

**Review scope:** Codebase re-entry and LP-002 (Strengthen Loan Dimension Modeling).

## Confirmed code observations

| Component | Current behavior | Follow-up |
| --- | --- | --- |
| `staging/standardize_columns.py` | `load_column_map()` checks whether its config path exists before calling `pd.read_csv()`. | Consider targeted `try/except` around file reading, preserve explicit schema precondition checks, and log actionable errors. |
| `staging/standardize_columns.py` | Checks mapping length against the staged DataFrame's column count. | Count equality does not prove that a mapping matches the correct source layout; investigate schema-version verification. |
| `validation/checks_schema.py` | Expects exactly 108 columns. | Investigate deriving an expected width from a verified, approved schema configuration instead of a global constant. |
| `validation/checks_schema.py` | Defines `MAX_NULL_PCT_LOAN_ID` and `MAX_NULL_PCT_RPT_PD`, but directly checks null counts against zero. | Remove unused thresholds or intentionally implement threshold-based rules. |
| `validation/checks_schema.py` | Uses file-level success/failure booleans. The runner continues checking other discovered files after one failure. | Count total/passed/failed files; later consider structured per-file findings. |
| `validation/checks_schema.py` | Checks an optional `unused_field` for null values. | Reconcile this with the newer `reference_pool_id` field mapping and source layout. |
| `orchestrator/run_pipeline.py` | Runs ingestion followed by validation; standardization is not included. | Align orchestration with validation's expectation of `*_named.parquet` files. |
| `warehouse/run_sql.py` | Logs statement failures and continues rather than consistently failing the process. | Decide how SQL failures should propagate to callers and future CI jobs. |
| `.gitignore` | Includes global `*.csv` and `.github/` exclusions. | Verify intended version control of schema metadata CSVs and future GitHub Actions workflows. |
| `architecture/pipeline_architecture.md` | The architecture flow code fence appears to remain open in the committed document. | Repair Markdown rendering in a documentation-focused change. |
| `modeling/star_schema.sql` | `dim_loan` selects DISTINCT combinations of several attributes from performance data. | Measure loan ID uniqueness and attribute stability before deciding the dimension's intended grain. |

## Dependency and workspace housekeeping (deferred)

- **Observed:** On GitHub, `requirements.txt` and `requirements.lock` currently contain identical dependency listings. Revisit the intended role of each file, then separate direct project dependencies from any reproducible lock strategy. Do not change dependencies during the current code walkthrough.
- **User-confirmed:** Untracked `env` and `list` came from a separate Bash-versus-Zsh learning/cleanup exercise. Keep them out of LP-002 commits. Inspect and remove or relocate them only when ready; their contents have not been reviewed here.

## Proposed validation enhancements

- Report counts of files checked, files passed, and files failed, while retaining the current overall Boolean result for now.
- Distinguish file-level failure counts from individual rule violations within a file.
- Review fail-fast behavior versus collecting multiple failures per file.
- Validate approved schema variants using glossary metadata, not column count alone.
- Add model-integrity tests once the intended grains have been established.

- Consider semantic and temporal validation beyond required-column presence: confirm loan IDs and reporting periods are populated and well-formed, and investigate reporting-period relationships to origination/acquisition dates using the official source definitions. Do not assume an older loan's later monthly report is invalid; establish business rules first.

- **Proposed decision (pending source-spec verification):** Treat invalid `monthly_reporting_period` values as validation failures rather than warnings. Check the source's documented format, normalize legitimate five-digit `MMYYYY` values where leading zero is lost, and validate real calendar months (1–12), reasonable year bounds, and safe parsing before modeling. Report failures clearly and ensure orchestration blocks downstream modeling on failure. This remains **not implemented**.

- **Stale artifact risk (observed design gap, not yet reproduced):** `run_schema_checks()` scans all matching `*_named.parquet` files without proving they were produced by the current successful standardization run. Old named Parquet files could pass validation after a new run fails or skips standardization. Plan to connect the orchestrator stages, validate explicitly expected current-run outputs (for example via an output manifest/run ID), and stop downstream processing on failure. Distinguish a separately invoked validation command from automatic continuation by the orchestrator.

- **CLI exit-code gap:** `validation/checks_schema.py` calls `run_schema_checks()` in its `__main__` guard but discards the returned Boolean. On a handled validation failure, it can log failure yet exit with status 0. The orchestrator instead turns a false result into nonzero status 2 via `sys.exit(main())`. Proposed fix: make standalone validation return a nonzero exit code while preserving its callable Boolean API, and test both invocation paths. **Not yet implemented.**

- **Ingestion failure propagation (observed):** `ingestion.run_ingestion()` logs a missing `data/raw/` directory and returns normally without raising an exception or signaling failure. `orchestrator.run_pipeline()` treats an exception-free return as success, logs ingestion complete, and moves on. Proposed improvement: use a clear failure contract (such as raising `FileNotFoundError` for required input missing) so the orchestrator logs the exception, returns a nonzero exit code, and does not proceed. Also assess handling of zero matching input files. **Not yet implemented.**

- **Empty-batch semantics (design discussion):** An incremental pipeline may legitimately have zero *new* files; in that case a successful no-op with clear logging is preferable to an error. Distinguish this from zero *available/matching* input files on initial setup or a missing input directory, which could indicate misconfiguration. Decide and test the expected contract for full-load versus incremental runs, using explicit input discovery / processed-file state rather than assuming any zero-file case is success. **Policy not finalized; no implementation change.**

- **Unmatched-input and stale-success guardrail (user observation):** A filename typo or unexpected suffix can cause a legitimate raw input to be skipped by `acquisition_*.csv` / `performance_*.csv`, while older `*_named.parquet` files remain in staging and pass schema checks. Proposed investigation: report discovery directory and expected patterns, total candidate files and matched/unmatched names, files actually processed this run, and which standardized artifacts are eligible for validation. Differentiate a confirmed successful no-op from an apparent success based on stale output. Design how an unexpected or unmatched file should alert or fail, rather than assume no new files. **Not implemented.**

## Future UI, API, and deployment integration (planning only)

- **User objective:** Evolve the pipeline into a usable web application as we approach online deployment and GitHub Actions, while preserving the core learning goals in backend, data, and AWS/cloud engineering.
- **Proposed architecture:** Independent ingestion/staging/validation/warehouse/modeling/analytics pipeline -> documented read-only API boundary (FastAPI candidate) -> dashboard/UI. Treat the API as a consumer of approved analytics outputs and pipeline-run metadata, not as a direct browser connection to DuckDB or raw data.
- **Initial UI scope candidates:** Monthly trends, active-loan counts, outstanding principal balance, average interest rate, and pipeline/data-quality run status. Verify the meaning and correctness of each metric before surfacing it.
- **Sequence:** Stabilize pipeline behavior and model semantics; establish tested analytics outputs; design API response contracts; prototype UI (Streamlit vs separate frontend to be decided); then deploy with GitHub Actions testing/deployment automation and an appropriate cloud host.
- **Controls to design:** Authentication/authorization if nonpublic access, safe query/filter limits, logging/monitoring, secrets management, deployment environments, budgets/cost alerts, and the ability to distinguish stale from freshly processed datasets. Any future trigger/reprocess controls require explicit safeguards and auditing.
- **Status:** Planning only. No UI/API/framework, AWS deployment service, hosting budget, or implementation timeline has been finalized. Keep UI scope outside the LP-002 loan-dimension modeling acceptance criteria; organize it as separate follow-on work.

- **End-to-end success contract / GitHub Actions (review discussion):** `orchestrator/run_pipeline.py` returns `0` after ingestion and schema validation alone; it does not currently invoke standardization, warehouse setup, modeling, or analytics. An automated job that treats this exit code as full-pipeline success could show a misleading green status while warehouse/analytics outputs remain absent or stale. Define named execution modes or an explicit full-run contract; order stages with appropriate prerequisites, propagate downstream failures, and add end-to-end tests before claiming a full refresh or publishing dashboard metrics. **Not implemented.**

- **Partial standardization on exception (review finding):** `staging/standardize_columns.py` loops over eligible Parquet files in `main()` without catching exceptions from `standardize_one()`. If a later file raises `ValueError` for a column-map width mismatch, the loop stops, and subsequent files are not processed. Earlier `_named.parquet` outputs already written may remain, leaving a partially completed run. Fail-fast behavior is useful, but later design should track per-run outputs/completion and prevent downstream validation or publication from treating partial or stale artifacts as a complete refresh. Consider whether transactional/atomic publication or a manifest is appropriate. **Not implemented.**

- **Structured stage results / per-file visibility (proposed):** Rather than only returning `None`, ingestion and standardization could expose a processing summary to the orchestrator: discovered/expected file count (when knowable from input discovery or a manifest), processed files, row counts, successful outputs, failed files with reasons, and files not attempted after a fail-fast exception. This would shorten debugging, distinguish incomplete batches from valid no-ops, inform validation eligibility, and eventually power a pipeline-status dashboard. Reporting is complementary to raising/propagating failures; do not convert an exception into a misleading success result. **Design proposal, not implemented.**

- **Fact-to-dimension unmatched records (review proposal):** An anti-join can reveal performance facts without a matching loan dimension. Investigate causes and quantify affected rows, unique loans, and metric impact before deciding whether this is expected or a quality failure. Retain source records and verify the relationship rules; do not automatically delete unmatched facts. **Not implemented.**

## LP-002 local model-integrity evidence (reported December 14, 2026)

User ran `analytics/check_model_integrity.sql` against their local DuckDB warehouse and supplied these results:

- `modeled.dim_loan`: 757 rows, 8 distinct non-null loan IDs, 749 rows beyond the intended one-row-per-loan grain. The eight listed loan IDs each had multiple dimension rows (counts 131, 131, 130, 130, 112, 50, 38, 35).
- `modeled.fact_loan_performance`: 757 fact rows, 757 distinct loan/month combinations, 0 extra loan/month rows in this dataset.
- Fact-to-dimension anti-join: 0 unmatched fact rows and 0 unmatched loan IDs.
- **Interpretation:** The dimension demonstrably violates the proposed one-row-per-loan grain in the current local dataset. Do not infer the root cause solely from `SELECT DISTINCT`; inspect variation in source descriptive columns, source layout mapping, and intended temporal semantics before changing `star_schema.sql`. Successful fact uniqueness and relationship tests do not prove that all source fields or analytics are correct.
- **December 16 local query 6 results:** For each of 8 loans, `channel`, `seller_name`, `loan_purpose`, and `property_type` each have exactly one observed category (including null). Servicer categories per loan are `1, 1, 2, 1, 3, 2, 2, 2` for a total of **14 expected distinct loan/attribute combinations** if the committed six-column `SELECT DISTINCT` view definition is applied to this same source. Raw source rows per loan exactly match the previously reported dimension rows (`131, 131, 130, 130, 112, 50, 38, 35`).
- **New discrepancy / hypothesis:** The existing 757-row `modeled.dim_loan` does **not** appear consistent with the committed `modeling/star_schema.sql` projection, which should yield 14 rows on the observed source. Investigate whether DuckDB's stored view definition was never refreshed after the SQL source changed (or whether the local SQL differs). This is not yet proven. Do not blindly rewrite or rebuild until checking the view definition and comparing a fresh source projection to the stored view.
- **December 22, 2026 stored view SQL inspection (root cause confirmed for the 757 vs 14 discrepancy):** User inspected `duckdb_views()` for `modeled.dim_loan`. The live DuckDB view definition is `CREATE VIEW modeled.dim_loan AS SELECT loan_id, channel, seller_name, servicer_name, loan_purpose, property_type FROM raw.performance_all WHERE (loan_id IS NOT NULL);`. It **omits `DISTINCT`**, unlike the checked-in `modeling/star_schema.sql`. This explains 757 source rows passing through the existing view versus 14 unique projected combinations from the current SQL. **Next:** Reapply the intended six-column view definition deliberately to the local DuckDB warehouse, verify counts and saved SQL, then decide how to reach the proposed one-row-per-loan dimension grain without erasing valid servicer history. A view refresh is not the final LP-002 modeling decision. No database change has been executed by the assistant.

- **December 22, 2026 query 7 result (confirmed from user run):** `current_dimension_rows = 757`, while `rows_from_current_source_definition = 14`. This demonstrates that the live `modeled.dim_loan` view result and the six-column `SELECT DISTINCT` source projection differ in the same database. **Hypothesis, not yet proven:** The saved view definition is older or otherwise different from the committed SQL. Next, inspect its actual stored SQL with `SELECT sql FROM duckdb_views() WHERE schema_name = 'modeled' AND view_name = 'dim_loan'` and compare against the current local `modeling/star_schema.sql`. Avoid overwriting the view until this discrepancy is explained. Even if view refresh reduces rows to 14, the proposed one-row-per-loan design still needs an explicit policy for servicer changes. No modeling implementation has been changed.

- **December 22, 2026 local view refresh verified:** User executed `CREATE OR REPLACE VIEW modeled.dim_loan` using the six-column `SELECT DISTINCT` projection and reported **14 dimension rows and 8 unique loans**. This verifies the earlier 757-versus-14 mismatch was caused by the saved DuckDB view omitting `DISTINCT`. The local DuckDB view was updated; **LP-002 model grain is not yet resolved** (14 rows still exceed eight unique loans), and no final schema design or deployed code has been completed. Next investigate servicer variation by reporting period and agree whether the dimension should represent current attributes or historical versions, including proper time-aware joins.

- **December 22, 2026 historical-servicer decision (user preference; implementation pending):** User favors preserving loan-servicer history for auditability, traceability and accurate point-in-time analytics instead of flattening past assignments to the current servicer. An SCD Type 2 loan-dimension versioning approach is a candidate, but a separate servicer-assignment history or an as-of relationship from monthly facts may also fit. First validate whether `servicer_name` values and `monthly_reporting_period` truly represent servicing responsibility at that period; reporting periods must not be presented as exact transfer event timestamps without supporting source documentation. Define one row per loan-version if SCD2 is selected, nonoverlapping effective ranges and time-aware fact joins, and tests preventing balance inflation. **No modeling implementation or historical policy is final until source semantics are verified.**

- **December 26, 2026 observed servicer changes for loan 100829595540 (reported by user):** Query using `LAG(servicer_name)` yielded first observed `Other` in July 2009; `Fannie Mae/Seterus, Inc. As Subservicer` in July 2013; `Other` in October 2013; `Fannie Mae/Seterus, Inc. As Subservicer` in January 2014; `Other` in July 2017; and `None` displayed in October 2018. These are **changes in monthly reported labels**, not verified actual servicing transfers or transfer effective dates. The source output alone does not establish whether `None` is SQL NULL or text.
- **Official documentation nuance:** Fannie Mae's *Single-Family Loan Performance Dataset and Credit Risk Transfer - Glossary and File Layout* (Servicer Name field, page 1; https://www.fanniemae.com/media/document/pdf/cas-glossarypdf) explains that SF loan-performance disclosure uses `Other` when a servicer represents less than 1% of the current actual unpaid principal balance for the last month of a given quarter. Therefore switches into/out of `Other` **can reflect reporting thresholds or category suppression, not necessarily servicing transfers**. Preserve observed monthly labels and source provenance, avoid inventing named counterparties or exact transfer dates. Verify whether this glossary matches the specific local source variant and inspect source null semantics before choosing SCD2 or a loan-month servicer snapshot design.
- **December 26, 2026 null-value test completed (user-reported local query 2):** For loan `100829595540` in reporting period `102018`, `servicer_name` displays as `None`, `is_sql_null = True`, and `is_literal_none = <NA>`. The value is an actual SQL `NULL`, **not** the literal string `None` or evidence of another servicer. This means the previously counted third distinct category is a missing observation, not a named servicer. Keep SQL NULL distinct from the source's category `Other` and from identified servicers; don't manufacture transfer dates.
- **Candidate LP-002 modeling direction to evaluate:** Keep stable attributes (`loan_id`, `channel`, `seller_name`, `loan_purpose`, `property_type`) in a one-row-per-loan `dim_loan` and retain the source's period-specific `servicer_name` alongside the loan-month performance fact, preserving the raw monthly labels and NULL values for point-in-time reporting without claiming an exact transfer event. The eight sample loans have one observed category per stable attribute in current profiling, but wider-source data, correct field mapping, and business semantics should be validated before adopting this as a general contract. Add tests for dimension uniqueness, fact loan/month uniqueness, and no fanout. **Proposed only; no code change yet.**

- **December 26, 2026 LP-002 local implementation verified (user-reported transaction + assertions):** Local `modeling/star_schema.sql` moves `servicer_name` out of `modeled.dim_loan` into the monthly `modeled.fact_loan_performance` view, retaining `SELECT DISTINCT` for stable loan attributes and keeping other uncommitted file changes untouched. User applied SQL inside a transaction and verified **dimension rows / unique loans = (8, 8)**; **fact rows / unique loan-month keys = (757, 757)**; **fact rows after LEFT JOIN to dimension = 757**; **October 2018 known SQL NULL servicer record preserved = 1**. All four assertions passed. Results are on user's local sample and not evidence of full-dataset or CI coverage. Modeling changes remain **uncommitted locally** as of this observation. User requests a full review after implementing and committing. Next persist regression checks, commit only intended modeling/test files, then review code and tradeoffs end-to-end.

- **December 29, 2026 automated test checkpoint (user-reported):** User manually typed `tests/test_lp002_model_integrity.py`, corrected initial typing errors, and reported that all tests pass locally. This is a **user-reported pass**, not a verified CI result; exact local test contents/output have not yet been reviewed. Next stage and inspect only `modeling/star_schema.sql` and `tests/test_lp002_model_integrity.py`, check branch divergence and preserve unrelated uncommitted ingestion/validation files, then commit locally, reconcile remote notes, push, and complete the requested comprehensive engineering review. Tests currently rely on the local sample DB and fixed counts; future fixture-based CI coverage remains outstanding.

## Open questions and decisions pending

1. Which physical Fannie Mae source files and layout variants are actually present locally?
2. Should acquisition-style and performance-style attributes come from separate source files or a verified enhanced layout?
3. What precise grain and attribute-time semantics should `modeled.dim_loan` use?
4. What is the verified uniqueness key for the performance fact?
5. Which changes belong in LP-002, and which should become separate stabilization/testing tickets?

## Review approach

For each potential change, record:

- **Observation:** What the current source code or data shows.
- **Hypothesis:** A possible explanation or risk, not yet proven.
- **Decision:** The behavior we choose after comparing options.
- **Verification:** The test or evidence proving that the decision works.

## Status

- **Review:** In progress.
- **Implementation:** None of the proposed improvements above are marked complete.
- **Next:** Finish the walkthrough of `validation/checks_schema.py`, then review source data and model grain before refactoring LP-002.
