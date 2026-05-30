"""
Centralised column-rename tables that map every supported source schema
onto the canonical Web of Science (WoS) tag set used by the dashboard.

Each top-level key in :data:`COLUMN_MAPPINGS` is the lower-case name of
a supported database (``"scopus"``, ``"pubmed"``, ``"openalex"``, …) and
each inner mapping has the shape ``{source_column_name: wos_tag}``. The
ETL pipeline (see :func:`etl_pipeline.BibliometrixETL.run`) selects the
mapping from this dict by the user-supplied ``database`` argument and
then renames columns in a single ``df.rename(columns=...)`` pass.

Canonical WoS tags used as targets include:

- Identifiers: ``UT``, ``DI``, ``PMID``, ``SN``
- Content: ``TI``, ``AB``, ``DE`` (author keywords), ``ID`` (index keywords)
- Authorship: ``AU`` (surname), ``AF`` (full names), ``C1`` (affiliations),
  ``RP`` (reprint address)
- Venue: ``SO`` (source title), ``JI`` (abbreviated journal), ``PY`` (year),
  ``VL`` (volume), ``IS`` (issue), ``BP`` (begin page), ``EP`` (end page)
- Bibliometrics: ``TC`` (times cited), ``CR`` (cited references), ``DT``
  (document type), ``LA`` (language), ``PU`` (publisher), ``FU``/``FX``
  (funding)
- Special tokens used by post-processing: ``"Pagination"`` is a *temporary*
  placeholder for sources (Dimensions, PubMed) where ``BP`` and ``EP``
  are merged into a single column and must be split downstream.

Adding support for a new source therefore reduces to appending a new
sub-dictionary here — no other module needs to be changed.
"""

from typing import Dict

COLUMN_MAPPINGS: Dict[str, Dict[str, str]] = {
    'web_of_science': {
        'AB': 'AB',
        'AF': 'AF',
        'AU': 'AU',
        'BP': 'BP',
        'C1': 'C1',
        'CR': 'CR',
        'DE': 'DE',
        'DI': 'DI',
        'DT': 'DT',
        'EM': 'EM',
        'EP': 'EP',
        'FU': 'FU',
        'FX': 'FX',
        'ID': 'ID',
        'IS': 'IS',
        'JI': 'JI',
        'LA': 'LA',
        'PM': 'PMID',
        'PY': 'PY',
        'RP': 'RP',
        'SN': 'SN',
        'SO': 'SO',
        'TC': 'TC',
        'TI': 'TI',
        'UT': 'UT',
        'VL': 'VL',
    },
    'scopus': {
        'Abstract': 'AB',
        'Author full names': 'AF',
        'Authors': 'AU',
        'References': 'CR',
        'Affiliations': 'C1',
        'Author Keywords': 'DE',
        'Index Keywords': 'ID',
        'DOI': 'DI',
        'Document Type': 'DT',
        'Correspondence Address': 'RP',
        'Source title': 'SO',
        'Year': 'PY',
        'Cited by': 'TC',
        'Title': 'TI',
        'EID': 'UT',
        'Volume': 'VL',
        'Issue': 'IS',
        'Page start': 'BP',
        'Page end': 'EP',
        'PubMed ID': 'PMID',
        'Publisher': 'PU',
        'ISSN': 'SN',
        'Language of Original Document': 'LA',
    },
    'dimensions': {
        'Abstract': 'AB',
        'Authors': 'AU',
        'Authors (Raw Affiliation)': 'C1',  # Requires regex/special extraction
        'MeSH terms': 'DE',
        'DOI': 'DI',
        'PubYear': 'PY',
        'Publication Type': 'DT',
        'Corresponding Authors': 'RP',
        'Source title': 'SO',
        'Times cited': 'TC',
        'Title': 'TI',
        'Publication ID': 'UT',
        'Volume': 'VL',
        'Issue': 'IS',
        'Pagination': 'Pagination',  # Requires splitting into BP and EP
        'PMID': 'PMID',
        'Funding': 'FU',
        'Acknowledgements': 'FX',
    },
    'lens': {
        'Abstract': 'AB',
        'Author/s': 'AU',
        'Keywords': 'DE',
        'DOI': 'DI',
        'Publication Type': 'DT',
        'Publication Year': 'PY',
        'Source Title': 'SO',
        'Citing Works Count': 'TC',
        'Title': 'TI',
        'Lens ID': 'UT',
        'Volume': 'VL',
        'Issue': 'IS',
        'Start Page': 'BP',
        'End Page': 'EP',
        'PMID': 'PMID',
        'Funding': 'FU',
        'ISSNs': 'SN',
        'Open Access Colour': 'OA',
    },
    'pubmed': {
        'AB': 'AB',
        'FAU': 'AF',
        'AU': 'AU',
        'AD': 'C1',
        'MH': 'DE',
        'LID': 'DI',
        'PT': 'DT',
        'JT': 'SO',
        'DP': 'PY',
        'TI': 'TI',
        'PMID': 'UT',
        'VI': 'VL',
        'IP': 'IS',
        'PG': 'Pagination',
        'GR': 'FU',
        'TA': 'JI',
    },
    'cochrane': {
        'AB': 'AB',
        'AU': 'AU',
        'KY': 'DE',
        'DOI': 'DI',
        'SO': 'SO',
        'YR': 'PY',
        'TI': 'TI',
        'ID': 'UT',
        'SN': 'SN',
    },
    'openalex': {
        'id': 'UT',
        'title': 'TI',
        'abstract': 'AB',
        'publication_year': 'PY',
        'doi': 'DI',
        'type': 'DT',
        'cited_by_count': 'TC',
        'authors': 'AU',
        'author_full_names': 'AF',
        'affiliations': 'C1',
        'journal': 'SO',
        'keywords': 'DE',
        'references': 'CR',
        'volume': 'VL',
        'issue': 'IS',
        'first_page': 'BP',
        'last_page': 'EP',
        'pmid': 'PMID',
    }
}
