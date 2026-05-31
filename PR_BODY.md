# Source-agnostic ETL pipeline for Bibliometrix-Python (Extract → Transform → Validate + live API)

## Summary

This PR makes Bibliometrix-Python **source-agnostic**, replicating the conceptual robustness of R bibliometrix's `convert2df()`. It introduces a centralized ETL pipeline that turns heterogeneous bibliographic exports (Web of Science, Scopus, Dimensions, PubMed, Lens, Cochrane) — plus **live API queries** (OpenAlex, PubMed) — into a single, strictly-typed Web of Science schema that the dashboard and analytical functions can consume without crashing.

**Implementation level: Advanced** (API retrieval with pagination, rate-limiting and retries, reusing the same transformation pipeline as the file-based path).

## Problems in the current implementation that this PR addresses

- **No single entry point** like `convert2df()` → added `BibliometrixETL.run()` / `run_api()`.
- **Scattered transformation logic** → centralized in one `transform()` method, no monolith (Extract / Transform / Validate are separate, independently testable methods).
- **Weak type enforcement** → explicit type contracts (PY as 4-digit string, TC as int, multi-value fields as `list[str]`).
- **Poor null handling** → NaN/None systematically replaced with `""` (scalars) or `[]` (multi-value).
- **Implicit WoS dependency / incomplete column mapping** → declarative per-source mapping dictionaries.
- **Non-standard reference/citation parsing** → source-specific delimiters (e.g. newline for WoS `CR`).

## Architecture

**1. Dispatcher** — `extract()` in `www/services/etl_pipeline.py` routes each `(source, file_type)` pair to the right parser (reusing the existing `www/services/parsers.py`), raising clear `ValueError`/`FileNotFoundError`/`ImportError` instead of failing silently.

**2. Mapping dictionaries** — `www/services/column_mappings.py` holds one declarative `{source_column: WoS_tag}` table per database. Adding a new source = appending one sub-dictionary, no other module changes.

**3. Type contracts** — `transform()` enforces the schema in 7 documented phases: pre-processing (e.g. Dimensions affiliation extraction, pagination split into BP/EP), **SR computation reusing the existing `format_functions.format_sr_column`** (per the brief: SR is not rewritten from scratch), column rename, duplicate-column resolution, mandatory-column presence, type coercion, null cleaning.

**4. Validation** — `www/services/validator.py` programmatically verifies: all mandatory columns present, no NaN/None remaining, multi-value columns are `list[str]`.

**5. Live API (Advanced)** — `www/services/api_retriever.py`:
- **OpenAlex**: paginated `/works`, exponential backoff on 429/5xx (1-2-4-8-16s, cap 30s), per-page retry budget, abstract reconstruction from the inverted index; already-fetched rows are never dropped on error.
- **PubMed**: ESearch + EFetch, MEDLINE written to a race-free `tempfile.mkstemp` cleaned in `finally`, then **reusing** the existing `parse_pubmed_data` (no duplicated logic).

## Files

**New ETL modules** (~1,631 lines):
- `www/services/etl_pipeline.py` (768) — orchestrator
- `www/services/api_retriever.py` (376) — OpenAlex + PubMed clients
- `www/services/column_mappings.py` (176) — per-source mapping tables
- `www/services/validator.py` (135) — schema validator
- `test_etl_pipeline.py` (176) — end-to-end execution evidence harness

**Debugging / patches applied to existing analytical & service functions** (to make them work with non-WoS data instead of assuming WoS-only formats):
- `functions/get_annualproduction.py` — robust PY handling across sources
- `functions/get_worldmapcollaboration.py`
- `www/services/format_functions.py`, `histnetwork.py`, `biblionetwork.py`, `parsers.py`, `utils.py`
- `requirements.txt` — made `pywin32` Windows-only (`sys_platform == "win32"`) so `pip install` no longer fails on macOS/Linux; pinned `kaleido==0.2.1` (the version compatible with the existing plotly `to_image`/`write_image` calls).

## Execution evidence

End-to-end harness (`python test_etl_pipeline.py`) over four real source files:

| Source | Rows | PY filled | Assigned functions |
|---|---|---|---|
| Scopus (CSV) | 1000 | 100% | annual_production ✅ · co_citation ✅ · clustering_coupling ✅ |
| Dimensions (XLSX) | 500 | 100% | annual_production ✅ · co_citation N/A* · coupling N/A* |
| PubMed (TXT) | 10000 | 100% | annual_production ✅ · co_citation N/A* · coupling N/A* |
| Web of Science (TXT) | 500 | 100% | annual_production ✅ · co_citation ✅ · clustering_coupling ✅ |

**Result: `PASS=8  N/A=4  FAIL=0`** — all assigned functions run on every source.

\* Co-citation and bibliographic coupling are computed *from cited references* (CR). Dimensions and PubMed exports do not include a reference list, so these networks cannot be built — marked N/A rather than FAIL, consistent with the brief ("assuming the raw data contains the necessary underlying information").

## Dashboard demonstration

The Shiny dashboard (`shiny run app.py`) starts cleanly and serves HTTP 200, and the standardized DataFrame produced by the ETL allows non-WoS data (e.g. Scopus CSV) to be loaded and analyzed through the UI.

<!-- TODO: allega qui gli screenshot della dashboard con i dati Scopus caricati e i 3 grafici (Annual Production, Co-citation, Coupling) -->
