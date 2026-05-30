"""
Schema validator for the Bibliometrix ETL pipeline.

Ensures that the DataFrame produced by the ETL conforms to the canonical
Web of Science (WoS) schema required by the dashboard:

- All mandatory columns are present.
- No NaN/None values remain (the ETL must impute or drop them upstream).
- Multi-value columns (AU, AF, C1, CR, DE, ID) are ``list[str]``.
- Scalar columns are ``str`` (or numeric for TC).

This module is invoked at the end of every ETL run as a defensive contract:
if validation fails, downstream visualisation code is guaranteed not to see
malformed data.
"""

import logging
import pandas as pd
import numpy as np
from typing import List, Any

logger = logging.getLogger(__name__)

# Define the standard columns from the glossary
MANDATORY_COLUMNS: List[str] = [
    'DB', 'UT', 'DI', 'PMID', 'TI', 'SO', 'JI', 'PY', 'DT', 'LA', 'TC',
    'AU', 'AF', 'C1', 'RP', 'CR', 'DE', 'ID', 'AB', 'VL', 'IS', 'BP', 'EP', 'SR'
]

# Columns that MUST be list of strings in the final DataFrame
MULTIVALUE_COLUMNS: List[str] = ['AU', 'AF', 'C1', 'CR', 'DE', 'ID']

def validate_dataframe(df: pd.DataFrame, author_format: str = "surname") -> None:
    """
    Validate that ``df`` conforms to the standardised WoS schema.

    The check is split into three contracts:

    1. **Column presence** — every mandatory column from
       :data:`MANDATORY_COLUMNS` must exist. ``AU`` or ``AF`` is excluded
       depending on ``author_format``.
    2. **Null absence** — no column may contain NaN/None. The ETL is
       responsible for imputing missing values (typically with ``""`` for
       strings, ``0`` for TC, ``[]`` for multi-value columns).
    3. **Type contract** — multi-value columns must be lists of
       strings; scalar columns must be strings (except ``TC`` which is
       numeric: ``int``, ``float``, ``np.integer`` or ``np.floating``;
       booleans are explicitly rejected).

    Args:
        df: DataFrame produced by the ETL pipeline.
        author_format: Either ``"surname"`` (keep ``AU``, drop ``AF``)
            or ``"fullname"`` (keep ``AF``, drop ``AU``). Defaults to
            ``"surname"``.

    Raises:
        ValueError: With a descriptive message on the first contract
            violation. The function is fail-fast: it does not aggregate
            errors across columns.

    Returns:
        None. On success a confirmation message is printed to stdout.
    """
    # 1. Verify that all mandatory columns exist.
    # Both AU and AF are part of the canonical WoS glossary and are always
    # required. The ``author_format`` argument is kept for backward
    # compatibility with existing callers but no longer relaxes the contract.
    expected_cols = [col for col in MANDATORY_COLUMNS]

    missing_cols = [col for col in expected_cols if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Validation failed: Missing mandatory columns: {missing_cols}")

    # 2. Assert no NaN or None values remain in the DataFrame
    # Note: df.isna() checks for both NaN and None.
    for col in df.columns:
        null_count = df[col].isna().sum()
        if null_count > 0:
            raise ValueError(f"Validation failed: Column '{col}' contains {null_count} null/NaN values.")

    # 3. Assert type contracts:
    # Multi-value columns must be lists of strings.
    # Non-multi-value columns must be strings or ints.
    for col in df.columns:
        if col in MULTIVALUE_COLUMNS:
            # Check if all elements in the column are lists (and not strings or numbers)
            non_list_mask = df[col].apply(lambda x: not isinstance(x, list))
            non_list_count = non_list_mask.sum()
            if non_list_count > 0:
                sample_indices = df[non_list_mask].index[:3].tolist()
                raise ValueError(
                    f"Validation failed: Column '{col}' must contain only lists, "
                    f"but has {non_list_count} non-list elements (e.g. at indices {sample_indices})."
                )
            
            # Check if lists contain only strings
            def check_list_elements(lst: Any) -> bool:
                """Return True if ``lst`` is a list whose elements are all strings."""
                if not isinstance(lst, list):
                    return False
                return all(isinstance(x, str) for x in lst)
            
            invalid_elements_mask = df[col].apply(lambda x: not check_list_elements(x))
            invalid_elements_count = invalid_elements_mask.sum()
            if invalid_elements_count > 0:
                raise ValueError(
                    f"Validation failed: List elements in column '{col}' must be strings, "
                    f"but found invalid elements at {invalid_elements_count} rows."
                )
        else:
            # Non-multivalue columns must be scalar (str or int)
            if col == 'TC':
                # Check for integer/numeric type. Pandas/NumPy can store TC as
                # np.int64/np.float64 (from read_csv/read_excel), so we accept
                # any numeric type but reject booleans (bool is a subclass of int).
                def _is_numeric(x: Any) -> bool:
                    """Return True for any numeric scalar (int/float/numpy) except booleans."""
                    if isinstance(x, bool):
                        return False
                    return isinstance(x, (int, float, np.integer, np.floating))
                non_int_mask = df[col].apply(lambda x: not _is_numeric(x))
                if non_int_mask.any():
                    raise ValueError(f"Validation failed: Column 'TC' must contain numeric values.")
            else:
                # String columns
                non_str_mask = df[col].apply(lambda x: not isinstance(x, str))
                if non_str_mask.any():
                    non_str_count = non_str_mask.sum()
                    sample_vals = df[non_str_mask][col].head(3).tolist()
                    raise ValueError(
                        f"Validation failed: Column '{col}' must contain only strings, "
                        f"but has {non_str_count} non-string elements (sample values: {sample_vals})."
                    )

    logger.info("Validation passed: DataFrame conforms to the standardized WoS schema.")
