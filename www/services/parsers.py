"""
Plain-text parsers for legacy bibliographic export formats.

Each function here converts an on-disk export from one of three sources
— Web of Science (``.txt``/``.ciw``), PubMed MEDLINE (``.txt``), or
Cochrane Library (``.txt``) — into a Python ``list[dict]`` whose keys
are the two-letter (or short) field codes used by the originating
system. The dict is then fed to the ETL pipeline (see
:mod:`etl_pipeline`) for normalisation into the canonical WoS schema.

Each format follows roughly the same grammar:

- A record is a block of lines.
- Records are separated by a delimiter (blank line, ``ER`` marker, or
  ``Record #`` header).
- A field line starts with a key prefix (e.g. ``AU - Smith J``);
  continuation lines belong to the previous key.
"""

from typing import List, Dict, Any

from .utils import *


#### WEB OF SCIENCE PARSER ####
def parse_wos_data(datapath: str) -> List[Dict[str, Any]]:
    """
    Parse a Web of Science ``.txt`` / ``.ciw`` export into a list of records.

    The WoS plain-text format uses two-letter field codes (``AU``, ``TI``,
    ``SO``, …) on lines that begin in column 0; continuation lines are
    indented with two spaces and append to the previous key.

    A handful of fields (``DE``, ``C3``, ``EM``, ``FU``, ``FX``, ``WC``)
    are special-cased: their continuation lines are space-joined into a
    single string instead of accumulated as a list, because downstream
    code expects a flat string for those columns.

    Args:
        datapath: Absolute path to the WoS export file. The file is read
            assuming UTF-8 encoding.

    Returns:
        A list where each item is a dict ``{field_code: [value, ...]}``
        for one bibliographic record. The two header lines of the WoS
        file are intentionally skipped.
    """
    elem_data = []
    data = {}
    current_key = None

    with open(datapath, 'r', encoding='utf-8') as file:
        lines = file.readlines()

    for i, line in enumerate(lines[2:], start=2):
        # line = line.decode('utf-8')
        line = line.rstrip()
        if line.strip() != " " and line.strip() != "EF":
            if line.startswith("ER"):
                elem_data.append(data.copy())
                current_key = None
                data = {}
            elif line.startswith("  "):
                if current_key:
                    if current_key in data:
                        if current_key in {"DE", "C3", "EM", "FU", "FX", "WC"}:
                            current_value = " ".join(data[current_key]) + " " + line.strip()
                            data[current_key] = [current_value]
                        else:
                            data[current_key].append(line.strip())
                    else:
                        data[current_key] = [line.strip()]
            else:
                line = line.strip()
                key_value = line.split(" ", 1)
                if len(key_value) == 2:
                    key, value = key_value
                    data[key] = [value]
                    current_key = key

    return elem_data


#### PUBMED PARSER ####
def parse_pubmed_data(datapath: str) -> List[Dict[str, str]]:
    """
    Parse a PubMed MEDLINE ``.txt`` export into a list of records.

    The MEDLINE format uses ``KEY - value`` lines where ``KEY`` is a
    two-to-four letter code (e.g. ``PMID``, ``AU``, ``TI``, ``AB``).
    Lines without that prefix are treated as continuations of the
    previous key.

    When the same key appears multiple times in a record (typical for
    ``AU`` with many authors) the values are joined with ``;`` into a
    single string; the ETL pipeline later splits them back into a list.

    Args:
        datapath: Absolute path to the MEDLINE export file. The file is
            read assuming UTF-8 encoding.

    Returns:
        A list of dicts ``{key: value_string}``, one per record.
    """
    data = []
    current_record = {}
    
    with open(datapath, 'r', encoding='utf-8') as file:
        lines = file.readlines()
    
    for line in lines:
        # line = line.decode('utf-8')  # Decode the line from bytes to string
        if line.strip() == '':
            # If the line is empty, add the current record to the data
            if current_record:
                data.append(current_record)
                current_record = {}
            continue

        key_match = re.match(r'^([A-Z]+)\s*-\s*(.+)', line)
        if key_match:
            key = key_match.group(1)
            value = key_match.group(2)

            if key in current_record:
                current_record[key] += ';' + value
            else:
                current_record[key] = value
        else:
            # Add the content to the previous key
            current_record[key] += ' ' + line.strip()

    # Add the last record if present
    if current_record:
        data.append(current_record)

    return data


#### COCHRANE PARSER ####
def parse_cochrane_data(datapath: str) -> List[Dict[str, str]]:
    """
    Parse a Cochrane Library plain-text export into a list of records.

    Cochrane records are delimited by a ``Record #N`` header and use
    ``KEY: value`` lines (note the colon, in contrast to WoS/MEDLINE).
    Lines without that pattern are treated as continuations of the
    previous key.

    Two post-processing steps are applied per record:

    - The synthetic ``Record`` field (just a counter) is dropped.
    - If the abstract starts with ``"Abstract - Background"``, the
      first 22 characters are stripped so the abstract starts at the
      actual prose.

    Args:
        datapath: Absolute path to the Cochrane export file. The file
            is read assuming UTF-8 encoding.

    Returns:
        A list of dicts ``{key: value_string}``, one per record.
    """
    data = []
    current_record = {}
    
    with open(datapath, 'r', encoding='utf-8') as file:
        lines = file.readlines()
    
    for line in lines:
        line = line.strip()
        if not line:
            # If the line is empty, add the current record to the data
            if current_record:
                if 'Record' in current_record:
                    del current_record['Record']
                if 'AB' in current_record and current_record['AB'].startswith('Abstract - Background'):
                    current_record['AB'] = current_record['AB'][22:].strip()
                data.append(current_record)
                current_record = {}
            continue
        
        if line.startswith('Record #'):
            # If the line starts with 'Record #', it is the beginning of a new record
            if current_record:
                if b'Record' in current_record:
                    del current_record[b'Record']
                if b'AB' in current_record and current_record[b'AB'].startswith(b'Abstract - Background'):
                    current_record[b'AB'] = current_record[b'AB'][22:].strip()
                data.append(current_record)
                current_record = {}
            continue

        # Find columns with the format 'KEY: value'
        key_match = re.match(r'^([A-Z]{2,})\s*:\s*(.+)', line)
        if key_match:
            key = key_match.group(1)
            value = key_match.group(2)
            
            if key in current_record:
                current_record[key] += '; ' + value
            else:
                current_record[key] = value
        else:
            # If the line does not match the format 'KEY: value', add the content to the previous key
            if current_record:
                current_record[key] += ' ' + line.strip()

    # Add the last record if present
    if current_record:
        if 'Record' in current_record:
            del current_record['Record']
        if 'AB' in current_record and current_record['AB'].startswith('Abstract - Background'):
            current_record['AB'] = current_record['AB'][20:].strip()
        data.append(current_record)

    return data
