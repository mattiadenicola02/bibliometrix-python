"""
Source-agnostic ETL pipeline for the Bibliometrix dashboard.

This is the *core* module of the project. It accepts bibliographic
records from any of seven supported databases — Web of Science, Scopus,
Dimensions, Lens, PubMed, Cochrane, OpenAlex — and emits a single
DataFrame that conforms to the canonical Web of Science schema expected
by the rest of the dashboard. After the user picks a database in the
UI, every subsequent visualisation tab reads the *same* normalised
DataFrame: the visualisation code is decoupled from the original source
format.

The pipeline is organised in five named phases:

1. **Extract** (:meth:`BibliometrixETL.extract`) — load the raw file
   from disk and turn it into a DataFrame. Each source has its own
   parser (CSV via :func:`_read_csv_safe`, Excel via
   :func:`pandas.read_excel`, plain text via :mod:`parsers`, BibTeX via
   :class:`bibtexparser.bparser.BibTexParser`).
2. **Transform** (:meth:`BibliometrixETL.transform`) — rename columns
   per :data:`column_mappings.COLUMN_MAPPINGS`, split merged ``Pagination``
   fields, compute the *Short Reference* (``SR``) tag, resolve duplicate
   columns produced by aliased mappings, apply type contracts, and
   convert multi-value columns into ``list[str]``.
3. **Validate** (:meth:`BibliometrixETL.validate`) — delegate to
   :func:`validator.validate_dataframe` which fails fast if the schema
   contract is violated.
4. **Run** (:meth:`BibliometrixETL.run`) — orchestrate phases 1-3 for
   a file-based input.
5. **Run via API** (:meth:`BibliometrixETL.run_api`) — same as
   :meth:`run` but the Extract phase is replaced by a live call to
   :class:`api_retriever.APIRetriever`.

Defensive helpers (:func:`is_null`, :func:`_read_csv_safe`,
:func:`_open_text_safe`) are kept at module level so they can be
unit-tested independently of the orchestrator class.
"""

import os
import re
import io
import logging
import pandas as pd
import numpy as np
from typing import Union, List, Dict, Any

# Import local modules
from .parsers import parse_wos_data, parse_pubmed_data, parse_cochrane_data
from .column_mappings import COLUMN_MAPPINGS
from .validator import validate_dataframe, MANDATORY_COLUMNS, MULTIVALUE_COLUMNS
from .api_retriever import APIRetriever

logger = logging.getLogger(__name__)

# Attempt to import bibtexparser (should be installed via requirements.txt)
try:
    from bibtexparser.bparser import BibTexParser
except ImportError:
    BibTexParser = None


def is_null(val: Any) -> bool:
    """
    Container-safe null check used throughout the ETL.

    The standard :func:`pandas.isna` raises ``ValueError`` (or returns
    a boolean array) when called on a list, tuple, ``ndarray`` or
    ``Series``. The ETL frequently inspects heterogeneous cells (a
    column may contain a mix of strings, ``NaN``, and Python lists
    produced by previous transform steps), so we wrap :func:`pd.isna`
    with explicit handling for containers.

    Containers are *never* considered null even when empty: an empty
    list still represents a structurally valid (albeit value-less)
    multi-value cell, and the downstream validator distinguishes
    "missing column" from "empty list" intentionally.

    Args:
        val: Any value, scalar or container.

    Returns:
        ``True`` if ``val`` is :data:`None` or a scalar NaN.
        ``False`` for containers (``list``, ``tuple``, ``dict``,
        ``set``, ``numpy.ndarray``, ``pandas.Series``) and for any
        non-null scalar.
    """
    if val is None:
        return True
    if isinstance(val, (list, tuple, dict, set, np.ndarray, pd.Series)):
        return False
    return pd.isna(val)


# Encodings tried in order when a source file is not valid UTF-8. latin-1
# is kept last because it cannot fail (it maps every byte to a codepoint),
# so it acts as the universal fallback.
_ENCODING_FALLBACKS = ("utf-8", "utf-8-sig", "cp1252", "latin-1")

# Placeholder tokens (case-insensitive) that legacy exports use in place
# of a real missing value. We treat them as null during cleaning so that
# the validator's type contracts see uniform "" / [] / 0 rather than the
# literal strings "nan" / "null" / "none". A frozenset is used for O(1)
# membership lookup; the contents are matched against `.strip().lower()`.
_NULL_STRINGS = frozenset({"nan", "null", "none", ""})


def _read_csv_safe(path: str, **kwargs: Any) -> pd.DataFrame:
    """
    :func:`pandas.read_csv` wrapper with an encoding fallback chain.

    Reads ``path`` trying each encoding in :data:`_ENCODING_FALLBACKS`
    in order. Real-world exports are unfortunately not always UTF-8:

    - Scopus and Dimensions exports created on Windows locales are
      typically ``cp1252``.
    - Legacy PubMed dumps occasionally ship as ``latin-1``.

    ``latin-1`` is positioned last because it physically cannot fail
    (every byte maps to a valid codepoint), so by the time we reach it
    the function is guaranteed to return.

    Args:
        path: Filesystem path to the CSV file.
        **kwargs: Forwarded verbatim to :func:`pandas.read_csv`
            (e.g. ``skiprows``, ``sep``, ``dtype``).

    Returns:
        The parsed :class:`pandas.DataFrame`.

    Raises:
        UnicodeDecodeError: Only if every encoding in the fallback
            chain rejects the file, which in practice cannot happen
            because ``latin-1`` accepts arbitrary byte sequences.
    """
    last_exc = None
    for enc in _ENCODING_FALLBACKS:
        try:
            return pd.read_csv(path, encoding=enc, **kwargs)
        except UnicodeDecodeError as exc:
            last_exc = exc
            continue
    raise last_exc if last_exc else UnicodeDecodeError("utf-8", b"", 0, 0, "unknown")


def _open_text_safe(path: str) -> str:
    """
    Read a text file as a single string, trying multiple encodings.

    Mirrors :func:`_read_csv_safe` but for the plain-text parsers
    (WoS, PubMed, Cochrane, BibTeX). Returns the decoded file content;
    same fallback rationale as :func:`_read_csv_safe`.

    Args:
        path: Filesystem path to a text file.

    Returns:
        The decoded file content.

    Raises:
        UnicodeDecodeError: Only if every encoding in the fallback
            chain rejects the file (effectively unreachable thanks to
            the ``latin-1`` fallback).
    """
    last_exc = None
    for enc in _ENCODING_FALLBACKS:
        try:
            with open(path, "r", encoding=enc) as f:
                return f.read()
        except UnicodeDecodeError as exc:
            last_exc = exc
            continue
    raise last_exc if last_exc else UnicodeDecodeError("utf-8", b"", 0, 0, "unknown")


class BibliometrixETL:
    """
    Orchestrator for the source-agnostic bibliographic ETL pipeline.

    Mirrors the role played by R's ``convert2df`` in the original
    ``bibliometrix`` package: it exposes a single entry point
    (:meth:`run` for files, :meth:`run_api` for live queries) and
    sequences the Extract → Transform → Validate phases internally.

    The class is intentionally lightweight — it holds only a reference
    to :data:`column_mappings.COLUMN_MAPPINGS` and is safe to
    instantiate per-request from the Shiny server function.

    Attributes:
        mappings: Reference to :data:`COLUMN_MAPPINGS`; held as an
            instance attribute so subclasses or tests can inject a
            custom mapping table without monkey-patching the module.
    """
    def __init__(self) -> None:
        """Initialise the orchestrator with the default column mappings."""
        self.mappings: Dict[str, Dict[str, str]] = COLUMN_MAPPINGS

    def extract(self, data_path: str, source_db: str, file_type: str) -> pd.DataFrame:
        """
        Phase 1 — load raw bibliographic data from disk into a DataFrame.

        Dispatches to the appropriate parser based on
        ``(source_db, file_type)``:

        ============  =====================  ===========================
        Source        Supported file types   Parser
        ============  =====================  ===========================
        WoS           ``.txt``, ``.ciw``     :func:`parsers.parse_wos_data`
        WoS           ``.bib``               :class:`BibTexParser`
        Scopus        ``.csv``               :func:`_read_csv_safe`
        Scopus        ``.bib``               :class:`BibTexParser`
        Dimensions    ``.xlsx``              :func:`pandas.read_excel`
        Dimensions    ``.csv``               :func:`_read_csv_safe` (skiprows=1)
        Lens          ``.csv``               :func:`_read_csv_safe`
        PubMed        ``.txt``               :func:`parsers.parse_pubmed_data`
        Cochrane      ``.txt``               :func:`parsers.parse_cochrane_data`
        ============  =====================  ===========================

        Column names of the returned DataFrame are stripped of
        whitespace as a basic cleanup; no other normalisation happens
        in this phase.

        Args:
            data_path: Absolute path to the source file.
            source_db: Source database identifier. Case-insensitive;
                aliases ``"wos"`` and ``"the_lens"`` are accepted in
                addition to the canonical ``"web_of_science"`` /
                ``"lens"``.
            file_type: File extension, with or without the leading
                dot.

        Returns:
            A *raw* :class:`pandas.DataFrame` whose columns still use
            the source's native field names. Normalisation happens in
            :meth:`transform`.

        Raises:
            FileNotFoundError: If ``data_path`` does not exist.
            ValueError: If the database/file-type combination is not
                supported, or if the parsed DataFrame is empty.
            ImportError: If a ``.bib`` file is requested but
                ``bibtexparser`` is not installed.
        """
        source_db_key = source_db.lower().strip()
        # Normalise key names to match COLUMN_MAPPINGS keys
        if source_db_key == "wos":
            source_db_key = "web_of_science"
        elif source_db_key == "lens":
            source_db_key = "lens"

        file_type = file_type.lower().strip()
        if not file_type.startswith('.'):
            file_type = '.' + file_type

        # Check file existence
        if not os.path.exists(data_path):
            raise FileNotFoundError(f"Source file not found: {data_path}")

        raw_entries: List[Dict[str, Any]] = []
        df_raw: pd.DataFrame = pd.DataFrame()

        # Web of Science (wos)
        if source_db_key == "web_of_science":
            if file_type == ".bib":
                if BibTexParser is None:
                    raise ImportError("bibtexparser is not installed. Please install it to parse .bib files.")
                bib_parser = BibTexParser()
                bib_text = _open_text_safe(data_path)
                bib_data = bib_parser.parse(bib_text)
                raw_entries = bib_data.entries
                df_raw = pd.DataFrame(raw_entries)
            elif file_type in (".txt", ".ciw"):
                raw_entries = parse_wos_data(data_path)
                df_raw = pd.DataFrame(raw_entries)
            else:
                raise ValueError(
                    f"Unsupported file type '{file_type}' for Web of Science. "
                    f"Accepted formats: .txt / .ciw (plain-text export) or .bib (BibTeX)."
                )

        # Scopus
        elif source_db_key == "scopus":
            if file_type == ".bib":
                if BibTexParser is None:
                    raise ImportError("bibtexparser is not installed. Please install it to parse .bib files.")
                bib_parser = BibTexParser()
                bib_text = _open_text_safe(data_path)
                bib_data = bib_parser.parse(bib_text)
                raw_entries = bib_data.entries
                df_raw = pd.DataFrame(raw_entries)
            elif file_type == ".csv":
                df_raw = _read_csv_safe(data_path)
            else:
                raise ValueError(
                    f"Unsupported file type '{file_type}' for Scopus. "
                    f"Accepted formats: .csv or .bib (BibTeX)."
                )

        # Dimensions
        elif source_db_key == "dimensions":
            if file_type == ".xlsx":
                df_raw = pd.read_excel(data_path, skiprows=1)
            elif file_type == ".csv":
                df_raw = _read_csv_safe(data_path, skiprows=1)
            else:
                raise ValueError(
                    f"Unsupported file type '{file_type}' for Dimensions. "
                    f"Accepted formats: .xlsx or .csv."
                )

        # Lens.org
        elif source_db_key in ("lens", "the_lens"):
            if file_type == ".csv":
                df_raw = _read_csv_safe(data_path)
            else:
                raise ValueError(
                    f"Unsupported file type '{file_type}' for Lens.org. "
                    f"Accepted format: .csv."
                )

        # PubMed
        elif source_db_key == "pubmed":
            if file_type == ".txt":
                raw_entries = parse_pubmed_data(data_path)
                df_raw = pd.DataFrame(raw_entries)
            else:
                raise ValueError(
                    f"Unsupported file type '{file_type}' for PubMed. "
                    f"PubMed exports must be MEDLINE/PubMed-format .txt files "
                    f"(there is no PubMed .csv export) — make sure the selected "
                    f"database matches the file you uploaded."
                )

        # Cochrane
        elif source_db_key == "cochrane":
            if file_type == ".txt":
                raw_entries = parse_cochrane_data(data_path)
                df_raw = pd.DataFrame(raw_entries)
            else:
                raise ValueError(
                    f"Unsupported file type '{file_type}' for Cochrane Library. "
                    f"Accepted format: .txt (Cochrane plain-text export)."
                )

        else:
            raise ValueError(f"Unknown database source '{source_db}'")

        if df_raw.empty:
            raise ValueError(f"Extracted data is empty for file: {data_path}")

        # Basic cleanup: strip column names
        df_raw.columns = [str(col).strip() for col in df_raw.columns]
        return df_raw

    def transform(self, df_raw: pd.DataFrame, source_db: str, file_type: str, author_format: str = "surname") -> pd.DataFrame:
        """
        Phases 2-3 — normalise the raw DataFrame into the canonical WoS schema.

        Executed in this order:

        1. **Pre-processing.** Dimensions-specific extraction of
           ``C1`` (affiliations) from the raw authors string; split of
           merged ``Pagination`` fields into ``BP`` / ``EP`` for
           Dimensions and PubMed.
        2. **SR computation.** A *Short Reference* (``SR``) is built
           for every row by calling
           :func:`format_functions.format_sr_column`. Missing fields
           are coerced to empty strings before the call to avoid
           ``AttributeError`` on float-NaN cells.
        3. **Column renaming.** A single
           :meth:`pandas.DataFrame.rename` call applies the
           source-specific mapping from :data:`COLUMN_MAPPINGS`.
        4. **Duplicate-column resolution.** If two source columns
           rename to the same WoS tag, multi-value columns are
           merged element-wise and scalar columns take the first
           non-null, non-placeholder value.
        5. **Column presence.** Any mandatory WoS tag still missing
           is initialised with ``""`` (scalar) or ``[]`` (multi-value).
        6. **Type contracts.** Scalar columns are coerced to stripped
           strings; ``PY`` to a 4-digit year string; ``TC`` to an
           integer (defaulting to 0); multi-value columns to
           ``list[str]`` using a source-dependent delimiter.
        7. **Author format.** Drops the column not selected by
           ``author_format`` and trims the schema down to exactly the
           mandatory columns.

        Args:
            df_raw: DataFrame returned by :meth:`extract`.
            source_db: Same identifier passed to :meth:`extract`.
            file_type: Same identifier passed to :meth:`extract`.
            author_format: ``"surname"`` keeps ``AU`` and drops
                ``AF``; ``"fullname"`` does the opposite. Defaults to
                ``"surname"``.

        Returns:
            A schema-compliant :class:`pandas.DataFrame` ready for
            :meth:`validate`.

        Raises:
            ValueError: If no column mapping exists for ``source_db``.
        """
        # 1. Normalise database source name
        source_db_key = source_db.lower().strip()
        if source_db_key == "wos":
            source_db_key = "web_of_science"
        elif source_db_key == "lens":
            source_db_key = "lens"

        mapping = self.mappings.get(source_db_key, {})
        if not mapping:
            raise ValueError(f"No column mappings found for database source: {source_db}")

        df = df_raw.copy()

        # 2. Database-specific pre-processing before column renaming
        # Extract C1 (Affiliations) for Dimensions from raw authors string if applicable
        if source_db_key == "dimensions" and "Authors (Raw Affiliation)" in df.columns:
            # Save Raw Affiliation extraction so we can map it to C1
            df["C1_extracted"] = df["Authors (Raw Affiliation)"].apply(
                lambda val: "; ".join(re.findall(r'\((.*?)\)', str(val))) if pd.notna(val) else ""
            )
            # Override mapping for dimensions C1 to map to our extracted helper column
            mapping = mapping.copy()
            if "Authors (Raw Affiliation)" in mapping:
                del mapping["Authors (Raw Affiliation)"]
            mapping["C1_extracted"] = "C1"

        # Split Pagination into BP and EP for Dimensions and PubMed if present
        if "Pagination" in mapping and mapping["Pagination"] in df.columns:
            pag_col = mapping["Pagination"]
            def get_bp(val: Any) -> str:
                """Return the begin-page portion of a ``"123-456"`` pagination string."""
                if is_null(val): return ""
                if isinstance(val, (list, tuple, np.ndarray, pd.Series)):
                    val = val[0] if len(val) > 0 else ""
                parts = re.split(r'[-–—]', str(val))
                return parts[0].strip() if len(parts) > 0 else ""
            def get_ep(val: Any) -> str:
                """Return the end-page portion of a ``"123-456"`` pagination string."""
                if is_null(val): return ""
                if isinstance(val, (list, tuple, np.ndarray, pd.Series)):
                    val = val[0] if len(val) > 0 else ""
                parts = re.split(r'[-–—]', str(val))
                return parts[1].strip() if len(parts) > 1 else ""
            
            df["BP"] = df[pag_col].apply(get_bp)
            df["EP"] = df[pag_col].apply(get_ep)

        # 3. Calculate Short Reference (SR) using the codebase's existing function format_sr_column
        # To call format_sr_column, we must pass the row as a dictionary, the source, and file_type.
        # But format_sr_column expects source name formatted as in format_functions (e.g. 'Web_of_Science', 'Scopus' etc.)
        source_db_fmt = {
            "web_of_science": "Web_of_Science",
            "scopus": "Scopus",
            "dimensions": "Dimensions",
            "lens": "The_Lens",
            "pubmed": "PubMed",
            "cochrane": "Cochrane"
        }.get(source_db_key, source_db)

        # Ensure correct file type format for format_sr_column (starts with .)
        ft = file_type.lower().strip()
        if not ft.startswith('.'):
            ft = '.' + ft

        def compute_sr_row(row: pd.Series) -> str:
            """
            Compute the Short Reference (``SR``) for a single DataFrame row.

            Delegates the heavy lifting to
            :func:`format_functions.format_sr_column` but sanitises the
            row first: NaN/None values are coerced to ``""`` because
            ``format_sr_column`` calls ``.split()`` on its inputs and
            would otherwise crash on float-NaN cells (common in
            PubMed/Dimensions when the author or journal is missing).
            Any unexpected error is swallowed with a warning so that
            SR computation can never abort the whole pipeline.
            """
            try:
                from .format_functions import format_sr_column
                row_dict = {
                    k: ("" if (v is None or (isinstance(v, float) and pd.isna(v))) else v)
                    for k, v in row.to_dict().items()
                }
                return format_sr_column(row_dict, source_db_fmt, ft)
            except Exception:
                # Last-resort fallback: never let SR computation crash the pipeline.
                logger.warning("format_sr_column failed for row", exc_info=True)
                return ""

        df["SR"] = df.apply(compute_sr_row, axis=1)

        # 4. Rename columns according to mapping
        df = df.rename(columns=mapping)

        # Resolve duplicate columns if any exist
        if df.columns.duplicated().any():
            dup_cols = df.columns[df.columns.duplicated()].unique()
            for col in dup_cols:
                col_df = df[col]
                if isinstance(col_df, pd.DataFrame):
                    # Combine columns row-wise
                    if col in MULTIVALUE_COLUMNS:
                        def merge_rows(row: pd.Series) -> List[str]:
                            """
                            Merge duplicate multi-value columns into a single ``list[str]``.

                            Iterates the duplicate-column slice of one row,
                            flattening any container values and splitting
                            semicolon-joined strings; null/empty/``"nan"``
                            placeholders are dropped.
                            """
                            merged = []
                            for val in row:
                                if isinstance(val, (list, tuple, np.ndarray, pd.Series)):
                                    for x in val:
                                        if x is not None and str(x).strip():
                                            merged.append(str(x).strip())
                                elif pd.notna(val) and str(val).strip():
                                    val_str = str(val).strip()
                                    for x in val_str.split(';'):
                                        if x.strip():
                                            merged.append(x.strip())
                            return merged
                        combined = col_df.apply(merge_rows, axis=1)
                    else:
                        def first_valid(row: pd.Series) -> str:
                            """Return the first non-null, non-placeholder string in a row of duplicates."""
                            for val in row:
                                if pd.notna(val) and str(val).strip().lower() not in _NULL_STRINGS:
                                    return str(val).strip()
                            return ""
                        combined = col_df.apply(first_valid, axis=1)
                    
                    df = df.drop(columns=[col])
                    df[col] = combined

        # 5. Enforce columns presence. Ensure all mandatory columns exist.
        # Initialize missing columns with empty string or empty list as appropriate.
        for col in MANDATORY_COLUMNS:
            if col not in df.columns:
                if col in MULTIVALUE_COLUMNS:
                    df[col] = [[] for _ in range(len(df))]
                else:
                    df[col] = ""

        # Set DB column explicitly
        db_names_map = {
            "web_of_science": "WEB_OF_SCIENCE",
            "scopus": "SCOPUS",
            "dimensions": "DIMENSIONS",
            "lens": "THE_LENS",
            "pubmed": "PUBMED",
            "cochrane": "COCHRANE"
        }
        df["DB"] = db_names_map.get(source_db_key, source_db_key.upper())

        # 6. Apply type contracts & null cleaning
        # Scalar columns formatting (strings)
        scalar_cols = [col for col in MANDATORY_COLUMNS if col not in MULTIVALUE_COLUMNS and col != 'TC']
        def clean_scalar(x: Any) -> str:
            """
            Coerce any cell value into a clean scalar string.

            Containers are joined with ``"; "`` after dropping nulls and
            placeholder strings (``"nan"``/``"null"``/``"none"``/``""``);
            real ``NaN`` values become ``""``; everything else is
            stringified and stripped.
            """
            if x is None:
                return ""
            if isinstance(x, (list, tuple, np.ndarray, pd.Series)):
                cleaned_elems = [str(e).strip() for e in x if e is not None and str(e).lower().strip() not in _NULL_STRINGS]
                return "; ".join(cleaned_elems)
            if pd.isna(x):
                return ""
            val_str = str(x).strip()
            if val_str.lower() in ('nan', 'null', 'none'):
                return ""
            return val_str

        for col in scalar_cols:
            df[col] = df[col].apply(clean_scalar)
        
        # Standardize Journal Name (SO) - convert to uppercase if not empty
        df["SO"] = df["SO"].str.upper()

        # Publication Year (PY): Extract 4-digit format
        def clean_year(val: Any) -> str:
            """Extract a 4-digit year from arbitrary input; return ``""`` if none is found."""
            if is_null(val):
                return ""
            if isinstance(val, (list, tuple, np.ndarray, pd.Series)):
                val = val[0] if len(val) > 0 else ""
            val_str = str(val).strip()
            match = re.search(r'\d{4}', val_str)
            return match.group(0) if match else ""
        df["PY"] = df["PY"].apply(clean_year)

        # Times Cited (TC): Cast to integer and replace nulls with 0
        def clean_tc(val: Any) -> int:
            """
            Coerce a citation count to ``int``, defaulting to ``0``.

            Accepts ``"12.0"``-style strings (some sources export the
            counter as a float) and unwraps single-element containers.
            """
            if is_null(val):
                return 0
            if isinstance(val, (list, tuple, np.ndarray, pd.Series)):
                val = val[0] if len(val) > 0 else 0
            if str(val).strip().lower() in _NULL_STRINGS:
                return 0
            try:
                # Handle floats represented as string, e.g. "12.0"
                return int(float(str(val).strip()))
            except ValueError:
                return 0
        df["TC"] = df["TC"].apply(clean_tc)

        # Multi-value columns: split string into list[str], replace nulls with []
        # Custom delimiters by column/source
        for col in MULTIVALUE_COLUMNS:
            # Detect default delimiter based on source
            default_delim = ';'
            if source_db_key == "web_of_science" and col == "CR":
                default_delim = '\n'  # references in WoS txt are separated by newline
            elif source_db_key == "web_of_science" and col in ("AU", "AF") and ft == ".bib":
                default_delim = ' and '
            elif source_db_key == "scopus" and col in ("AU", "AF") and ft == ".bib":
                default_delim = ' and '

            def convert_to_list(val: Any, delim: str = default_delim) -> List[str]:
                """
                Convert a multi-value cell into a clean ``list[str]``.

                If ``val`` is already a container it is flattened and
                cleaned in place. Otherwise the string is split first
                on ``delim`` (source-specific: ``";"``, ``"\\n"`` or
                ``" and "``), and if ``delim`` is absent it falls back
                to ``";"``. Empty/null/placeholder tokens are dropped.
                """
                if isinstance(val, (list, tuple, np.ndarray, pd.Series)):
                    # Clean the elements in list
                    cleaned = [str(x).strip() for x in val if x is not None and str(x).lower().strip() not in _NULL_STRINGS]
                    return cleaned
                if is_null(val):
                    return []
                val_str = str(val).strip()
                if not val_str or val_str.lower() in ('nan', 'null', 'none'):
                    return []

                # Semicolon is the standard internal delimiter. If the string contains semicolon, split it.
                # If there is another delimiter, we split on it.
                parts = []
                if delim in val_str:
                    parts = val_str.split(delim)
                elif ';' in val_str:
                    parts = val_str.split(';')
                else:
                    parts = [val_str]

                return [p.strip() for p in parts if p.strip()]

            df[col] = df[col].apply(convert_to_list)

        # 7. Keep the full standardized schema. Both AU (surname + initials)
        # and AF (full names) belong to the canonical WoS glossary, so we keep
        # both columns: dropping one would make downstream functions that read
        # the missing field fail with a KeyError. The ``author_format`` argument
        # is retained for backward compatibility with existing callers but no
        # longer prunes columns from the output schema.
        cols_to_keep = [col for col in MANDATORY_COLUMNS if col in df.columns]
        df = df[cols_to_keep]

        return df

    def validate(self, df_trans: pd.DataFrame, author_format: str = "surname") -> None:
        """
        Phase 3 — defensive schema check on the transformed DataFrame.

        Thin wrapper over :func:`validator.validate_dataframe`. Kept as
        a method on the orchestrator so callers can override or
        instrument it (e.g. in tests) without monkey-patching the
        validator module.

        Args:
            df_trans: DataFrame returned by :meth:`transform`.
            author_format: Same value as passed to :meth:`transform`;
                determines whether ``AU`` or ``AF`` is checked for
                presence.

        Raises:
            ValueError: On the first schema-contract violation; see
                :func:`validator.validate_dataframe` for the exact
                rules and message format.
        """
        validate_dataframe(df_trans, author_format=author_format)

    def run(self, data_path: str, source_db: str, file_type: str, author_format: str = "surname") -> pd.DataFrame:
        """
        Run the file-based ETL: Extract → Transform → Validate.

        This is the entry point used by the Shiny UI when the user
        uploads a file. It is *intentionally* tiny — the heavy lifting
        lives in the three phase methods so each can be tested in
        isolation.

        Args:
            data_path: Absolute path to the input file.
            source_db: Source database identifier; see :meth:`extract`
                for accepted values.
            file_type: File extension; see :meth:`extract`.
            author_format: ``"surname"`` (default) or ``"fullname"``.

        Returns:
            The validated, dashboard-ready DataFrame.

        Raises:
            FileNotFoundError: From :meth:`extract` when the path is
                missing.
            ValueError: From :meth:`extract`, :meth:`transform` or
                :meth:`validate` on any contract violation.
        """
        df_raw = self.extract(data_path, source_db, file_type)
        df_trans = self.transform(df_raw, source_db, file_type, author_format)
        self.validate(df_trans, author_format)
        return df_trans

    def run_api(self, query: str, source_db: str, max_results: int = 100, author_format: str = "surname") -> pd.DataFrame:
        """
        Run the API-based ETL: live query → Transform → Validate.

        Replaces the file-based :meth:`extract` with a call to
        :class:`api_retriever.APIRetriever`. Two sources are currently
        supported as live queries: OpenAlex (aliased as ``"alex"``)
        and PubMed. The query and ``max_results`` are sanitised before
        the network call so empty/whitespace queries or non-positive
        counts fail fast with a clear :class:`ValueError`.

        Args:
            query: Free-text search string. Must contain at least one
                non-whitespace character.
            source_db: Either ``"openalex"`` / ``"alex"`` or
                ``"pubmed"``.
            max_results: Cap on the number of records to retrieve.
                Coerced to ``int``; must be ``> 0``. Defaults to ``100``.
            author_format: ``"surname"`` (default) or ``"fullname"``.

        Returns:
            The validated, dashboard-ready DataFrame.

        Raises:
            ValueError: If ``query`` is empty, ``max_results`` is not
                a positive integer, the source is unsupported, or the
                live query returns zero rows.
        """
        # Guard: reject empty/whitespace-only queries before hitting the network.
        if not isinstance(query, str) or not query.strip():
            raise ValueError("API query cannot be empty. Please enter a search term.")
        # Guard: max_results must be a positive integer.
        try:
            max_results = int(max_results)
        except (TypeError, ValueError):
            raise ValueError("max_results must be a positive integer.")
        if max_results <= 0:
            raise ValueError("max_results must be greater than zero.")

        query = query.strip()
        source_db_key = source_db.lower().strip()
        retriever = APIRetriever()
        
        if source_db_key in ("openalex", "alex"):
            df_raw = retriever.query_openalex(query, max_results=max_results)
            file_type = ".json"
            source_db_key = "openalex"
        elif source_db_key == "pubmed":
            df_raw = retriever.query_pubmed(query, max_results=max_results)
            file_type = ".txt"
            source_db_key = "pubmed"
        else:
            raise ValueError(f"API extraction not supported for source database: {source_db}")
            
        if df_raw.empty:
            raise ValueError(f"No results found on {source_db} for query: '{query}'")
            
        df_trans = self.transform(df_raw, source_db_key, file_type, author_format)
        self.validate(df_trans, author_format)
        return df_trans
