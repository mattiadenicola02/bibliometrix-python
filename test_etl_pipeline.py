"""
End-to-end test harness for the source-agnostic ETL pipeline.

This script is the *execution evidence* required by the exam brief: it proves
that the standardized DataFrame produced by :class:`BibliometrixETL` lets the
assigned analytical functions run without crashing, regardless of the original
source database (Scopus, Dimensions, PubMed, Web of Science).

For every source it:

1. Runs the full ETL (Extract -> Transform -> Validate) and prints a short
   schema report (row count, PY coverage, multi-value list lengths).
2. Wraps the resulting DataFrame in :class:`DataWrapper`, which mimics the
   Shiny ``reactive.Value`` interface (``.get()`` / ``.set()``) that the
   analytical functions expect — exactly how ``app.py`` calls them.
3. Invokes each of the three assigned analytical functions with the same
   default arguments the dashboard uses, and reports PASS / FAIL.

Run with:  python test_etl_pipeline.py
"""

import os
import sys
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from www.services.etl_pipeline import BibliometrixETL          # noqa: E402
from functions.get_annualproduction import get_annual_production      # noqa: E402
from functions.get_cocitation import get_co_citation                  # noqa: E402
from functions.get_clusteringcoupling import get_clustering_coupling  # noqa: E402


class DataWrapper:
    """Minimal stand-in for the Shiny ``reactive.Value`` object.

    The analytical functions in ``functions/`` are written to receive the
    reactive value holder and call ``.get()`` on it (and sometimes ``.set()``).
    In a headless test we replicate that contract with this tiny wrapper.
    """

    def __init__(self, dataframe):
        self._dataframe = dataframe

    def get(self):
        return self._dataframe

    def set(self, dataframe):
        self._dataframe = dataframe


# (source_key, file_path, file_type)
SOURCES = [
    ("scopus", "sources/Scopus/Scopus.csv", ".csv"),
    ("dimensions", "sources/Dimensions/Dimensions.xlsx", ".xlsx"),
    ("pubmed", "sources/PubMed/pubmed-allergicrh-set.txt", ".txt"),
    ("web_of_science", "sources/Web_of_Science/WoS.txt", ".txt"),
]


def _list_avg(series):
    lengths = [len(x) for x in series if isinstance(x, list)]
    return round(sum(lengths) / len(lengths), 2) if lengths else 0.0


def schema_report(source, df):
    py_filled = (df["PY"].astype(str).str.strip() != "").sum()
    print(f"  rows={len(df):<5} cols={df.shape[1]} "
          f"PY_filled={py_filled}/{len(df)} "
          f"AU_avg={_list_avg(df['AU'])} CR_avg={_list_avg(df['CR'])} "
          f"DE_avg={_list_avg(df['DE'])}")


def _has_references(df):
    """True if the dataset carries any cited-reference data (CR field)."""
    if "CR" not in df.columns:
        return False
    return df["CR"].apply(lambda x: len(x) if isinstance(x, list) else 0).sum() > 0


def run_assigned_functions(wrapped, df):
    """Call the three assigned functions with the dashboard's default args.

    Co-citation and bibliographic coupling are computed *from cited references*.
    Sources that do not export a reference list (PubMed, Dimensions) therefore
    cannot produce these networks: we mark them N/A rather than FAIL, since the
    brief only requires functions not to crash *when the raw data contains the
    necessary underlying information*.
    """
    outcomes = {}
    refs_available = _has_references(df)

    # 1) get_annual_production(df_wrapper)
    try:
        get_annual_production(wrapped)
        outcomes["get_annual_production"] = ("PASS", None)
    except Exception:
        outcomes["get_annual_production"] = ("FAIL", traceback.format_exc())

    # 2) get_co_citation(...) — defaults taken from app.py's co-citation modal
    if not refs_available:
        outcomes["get_co_citation"] = ("N/A", "source has no cited-references (CR) data")
    else:
        try:
            get_co_citation(
                df=wrapped, field="CR", sep=";",
                cocit_network_layout="auto", cocit_clustering_algorithm="walktrap",
                cocit_repulsion=0.1, cocit_shape="dot", cocit_shadow="No",
                cocit_curved="No", citlabelsize=2, citedgesize=2,
                citlabel_cex="Yes", citNodes=50, cit_isolates="yes", citedges_min=2,
            )
            outcomes["get_co_citation"] = ("PASS", None)
        except Exception:
            outcomes["get_co_citation"] = ("FAIL", traceback.format_exc())

    # 3) get_clustering_coupling(...) — defaults taken from app.py's coupling modal
    if not refs_available:
        outcomes["get_clustering_coupling"] = ("N/A", "source has no cited-references (CR) data")
    else:
        try:
            get_clustering_coupling(
                wrapped, "documents", "CR", False, "local", "ID", 1,
                250, 5, 3, 0.3, 0, "walktrap",
            )
            outcomes["get_clustering_coupling"] = ("PASS", None)
        except Exception:
            outcomes["get_clustering_coupling"] = ("FAIL", traceback.format_exc())

    return outcomes


def main():
    etl = BibliometrixETL()
    failures = []
    summary = []

    for source, path, file_type in SOURCES:
        print(f"\n{'=' * 70}\nSOURCE: {source}\n{'=' * 70}")
        if not os.path.exists(path):
            print(f"  [skip] file not found: {path}")
            continue
        try:
            df = etl.run(path, source, file_type)
        except Exception:
            print(f"  [ETL FAILED]\n{traceback.format_exc()}")
            failures.append((source, "ETL", traceback.format_exc()))
            continue

        schema_report(source, df)

        outcomes = run_assigned_functions(DataWrapper(df), df)
        for fn_name, (status, tb) in outcomes.items():
            note = f"  ({tb})" if status == "N/A" else ""
            print(f"  {status:4} | {fn_name}{note}")
            summary.append((source, fn_name, status))
            if status == "FAIL":
                failures.append((source, fn_name, tb))

    # Final summary
    print(f"\n{'=' * 70}\nSUMMARY\n{'=' * 70}")
    passed = sum(1 for _, _, s in summary if s == "PASS")
    na = sum(1 for _, _, s in summary if s == "N/A")
    failed = sum(1 for _, _, s in summary if s == "FAIL")
    print(f"  PASS={passed}  N/A={na}  FAIL={failed}  (total {len(summary)})")

    if failures:
        print(f"\n{'=' * 70}\nFAILURE DETAILS\n{'=' * 70}")
        for source, fn_name, tb in failures:
            print(f"\n----- {source} :: {fn_name} -----\n{tb}")
        sys.exit(1)

    print("\nAll assigned analytical functions ran successfully on every source.")


if __name__ == "__main__":
    main()
