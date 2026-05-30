"""
Live API retrievers for the Bibliometrix ETL pipeline.

This module exposes :class:`APIRetriever`, a thin client that queries two
external bibliographic databases and returns results as ``pandas.DataFrame``
in the *raw* per-source format expected by the ETL pipeline (which then
normalises them through :mod:`column_mappings`):

- **OpenAlex** (``https://api.openalex.org``) — paginated REST API
  returning JSON. We reconstruct the inverted-index abstract, flatten
  authors/affiliations/biblio, and stream pages with an exponential-backoff
  retry budget on 429 and 5xx.
- **PubMed** (NCBI E-utilities ESearch + EFetch) — returns plain-text
  MEDLINE format which we delegate to :func:`parsers.parse_pubmed_data`
  via a temporary file.
"""

import os
import re
import time
import logging
import tempfile
import requests
import pandas as pd
from typing import List, Dict, Any, Optional

from .parsers import parse_pubmed_data

logger = logging.getLogger(__name__)

class APIRetriever:
    """
    API client for OpenAlex and PubMed to dynamically retrieve bibliographic data.

    The retriever is stateless apart from an identifying email address
    (recommended by both OpenAlex and the NCBI E-utilities for the
    *polite pool*). All HTTP calls are made with a descriptive
    ``User-Agent`` header to ease debugging if a request is rate-limited.

    Attributes:
        email: Contact email forwarded as ``mailto=`` to OpenAlex and in
            the User-Agent header.
        headers: HTTP headers reused across every request issued by the
            instance.
    """
    def __init__(self, email: str = "user@example.com") -> None:
        """
        Build a retriever identified by ``email``.

        Args:
            email: Contact address used by OpenAlex/PubMed to route us
                into the *polite pool* (higher rate-limit budget). A
                placeholder is used if the caller does not set one.
        """
        self.email: str = email
        self.headers: Dict[str, str] = {
            "User-Agent": f"BibliometrixPythonETL/1.0 (mailto:{self.email})"
        }

    def _reconstruct_openalex_abstract(self, inverted_index: Optional[Dict[str, List[int]]]) -> str:
        """
        Reassemble a textual abstract from OpenAlex's ``abstract_inverted_index``.

        OpenAlex distributes abstracts as a mapping
        ``{word: [position1, position2, ...]}`` instead of plain text
        (it sidesteps publisher copyright on the literal abstract). We
        invert that mapping back into a single string, ordered by
        position.

        Args:
            inverted_index: The raw ``abstract_inverted_index`` payload
                returned by OpenAlex, or ``None`` when no abstract is
                available.

        Returns:
            The reconstructed abstract as a space-separated string, or
            an empty string when the input is missing/malformed or any
            unexpected error occurs during reconstruction.
        """
        if not inverted_index or not isinstance(inverted_index, dict):
            return ""
        try:
            word_positions = []
            for word, positions in inverted_index.items():
                for pos in positions:
                    word_positions.append((pos, word))
            word_positions.sort()
            return " ".join([word for pos, word in word_positions])
        except Exception:
            return ""

    def query_openalex(self, query: str, max_results: int = 100) -> pd.DataFrame:
        """
        Query the OpenAlex ``/works`` endpoint and return raw bibliographic rows.

        Pages are streamed 100 rows at a time (the API maximum per page).
        For each work we extract a flat row whose columns mirror the keys
        expected by ``COLUMN_MAPPINGS["openalex"]``: ``id``, ``title``,
        ``abstract``, ``publication_year``, ``doi``, ``type``,
        ``cited_by_count``, ``authors``, ``author_full_names``,
        ``affiliations``, ``journal``, ``keywords``, ``references``,
        ``volume``, ``issue``, ``first_page``, ``last_page``, ``pmid``.

        Multi-value fields (authors, affiliations, references, keywords)
        are joined with ``"; "`` so they round-trip as strings; the ETL
        layer is responsible for splitting them back into lists.

        Reliability:
            - HTTP 429 (rate-limited) and 5xx are retried with exponential
              backoff (1, 2, 4, 8, 16 s capped at 30 s).
            - Up to ``MAX_RETRIES_PER_PAGE = 5`` consecutive transient
              failures are tolerated per page; afterwards the loop exits
              gracefully and we return whatever rows we already collected.
            - Network-level :class:`requests.exceptions.RequestException`
              is handled by the same retry budget.
            - Any other exception (e.g. JSON decode error) ends the loop
              without dropping already-fetched rows.

        Args:
            query: Free-text search string (the same string accepted by
                the OpenAlex web UI).
            max_results: Maximum number of rows to return. Pagination
                stops once this limit is reached; ``100`` is the default
                soft cap.

        Returns:
            ``pandas.DataFrame`` with one row per work. Empty DataFrame
            if no results were found.
        """
        url = "https://api.openalex.org/works"
        params = {
            "search": query,
            "per_page": min(max_results, 100),
            "page": 1
        }
        if self.email:
            params["mailto"] = self.email

        results = []
        fetched = 0
        # Retry budget per page: how many consecutive transient failures
        # (429, 5xx, timeouts) we tolerate before giving up on that page.
        MAX_RETRIES_PER_PAGE = 5
        retries = 0

        while fetched < max_results:
            try:
                response = requests.get(url, params=params, headers=self.headers, timeout=15)

                # Transient: rate limited. Back off with exponential delay,
                # capped by the retry budget so we never loop forever.
                if response.status_code == 429:
                    if retries >= MAX_RETRIES_PER_PAGE:
                        logger.warning(
                            "OpenAlex: rate-limit retry budget exhausted on page %s; stopping with %d results.",
                            params['page'], fetched,
                        )
                        break
                    sleep_s = min(2 ** retries, 30)
                    retries += 1
                    time.sleep(sleep_s)
                    continue

                # Transient: server error. Retry the same page within budget.
                if 500 <= response.status_code < 600:
                    if retries >= MAX_RETRIES_PER_PAGE:
                        logger.warning(
                            "OpenAlex: 5xx retry budget exhausted on page %s; stopping with %d results.",
                            params['page'], fetched,
                        )
                        break
                    sleep_s = min(2 ** retries, 30)
                    retries += 1
                    time.sleep(sleep_s)
                    continue

                response.raise_for_status()
                # Successful response → reset the retry counter for the next page.
                retries = 0
                data = response.json()

                works = data.get("results", [])
                if not works:
                    break

                for work in works:
                    # Extract authors (full names and initials)
                    authors_list = []
                    authors_full = []
                    affiliations_list = []
                    
                    for auth in work.get("authorships", []):
                        display_name = auth.get("author", {}).get("display_name", "")
                        if display_name:
                            authors_full.append(display_name)
                            # Format to initials: Surname I.
                            parts = display_name.split()
                            if len(parts) > 1:
                                surname = parts[-1]
                                initials = "".join([p[0] + "." for p in parts[:-1]])
                                authors_list.append(f"{surname} {initials}")
                            else:
                                authors_list.append(display_name)
                        
                        # Affiliations
                        for inst in auth.get("institutions", []):
                            inst_name = inst.get("display_name", "")
                            if inst_name and inst_name not in affiliations_list:
                                affiliations_list.append(inst_name)

                    # Extract publication venue
                    journal_name = ""
                    volume = ""
                    issue = ""
                    first_page = ""
                    last_page = ""
                    
                    loc = work.get("primary_location", {}) or {}
                    source = loc.get("source", {}) or {}
                    journal_name = source.get("display_name", "") or ""
                    
                    biblio = work.get("biblio", {}) or {}
                    volume = biblio.get("volume", "") or ""
                    issue = biblio.get("issue", "") or ""
                    first_page = biblio.get("first_page", "") or ""
                    last_page = biblio.get("last_page", "") or ""

                    # Keywords from concepts
                    concepts = work.get("concepts", []) or []
                    keywords = [c.get("display_name", "") for c in concepts if c.get("display_name")]

                    # Extract PMID and DOI
                    ids = work.get("ids", {}) or {}
                    pmid = ids.get("pmid", "")
                    if pmid:
                        pmid = str(pmid).replace("https://pubmed.ncbi.nlm.nih.gov/", "")
                    
                    doi = work.get("doi", "")
                    if doi:
                        doi = str(doi).replace("https://doi.org/", "")

                    # Cited references list
                    referenced_works = work.get("referenced_works", []) or []

                    work_flat = {
                        "id": work.get("id", ""),
                        "title": work.get("title", ""),
                        "abstract": self._reconstruct_openalex_abstract(work.get("abstract_inverted_index")),
                        "publication_year": str(work.get("publication_year", "")),
                        "doi": doi,
                        "type": work.get("type", ""),
                        "cited_by_count": work.get("cited_by_count", 0),
                        "authors": "; ".join(authors_list),
                        "author_full_names": "; ".join(authors_full),
                        "affiliations": "; ".join(affiliations_list),
                        "journal": journal_name,
                        "keywords": "; ".join(keywords),
                        "references": "; ".join(referenced_works),
                        "volume": str(volume),
                        "issue": str(issue),
                        "first_page": str(first_page),
                        "last_page": str(last_page),
                        "pmid": pmid,
                    }
                    results.append(work_flat)
                    fetched += 1
                    if fetched >= max_results:
                        break

                params["page"] += 1
                # Respect rate limits politely
                time.sleep(0.2)

            except requests.exceptions.RequestException as e:
                # Network-level transient error (timeout, connection reset).
                # Retry within the same budget so we don't drop already-fetched rows.
                if retries >= MAX_RETRIES_PER_PAGE:
                    logger.warning(
                        "OpenAlex: network retry budget exhausted (%s); stopping with %d results.",
                        e, fetched,
                    )
                    break
                sleep_s = min(2 ** retries, 30)
                retries += 1
                time.sleep(sleep_s)
                continue
            except Exception:
                # Non-transient (e.g. JSON decode error on a malformed page).
                # Stop the loop but keep whatever results we have collected.
                logger.exception("Error querying OpenAlex API")
                break

        return pd.DataFrame(results)

    def query_pubmed(self, query: str, max_results: int = 100) -> pd.DataFrame:
        """
        Query PubMed via NCBI E-utilities and return one row per article.

        The retrieval is a two-step process:

        1. **ESearch** — translate the textual ``query`` into a list of
           PMIDs (up to ``max_results``).
        2. **EFetch** — download the matching records in plain-text
           MEDLINE format. The MEDLINE blob is then written to a
           system-temp file and parsed by
           :func:`parsers.parse_pubmed_data`, which already knows how to
           normalise PubMed records into the dashboard schema.

        The temp file uses :func:`tempfile.mkstemp` (CWD-independent and
        race-free across concurrent users) and is deleted in a
        ``finally`` block so we never leave artefacts on disk.

        Args:
            query: Free-text PubMed query (the same syntax as
                ``https://pubmed.ncbi.nlm.nih.gov``).
            max_results: Cap on the number of PMIDs to fetch. Defaults
                to ``100``.

        Returns:
            ``pandas.DataFrame`` with PubMed records, or an empty
            DataFrame if ESearch/EFetch fail or no articles match.
        """
        esearch_url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"
        efetch_url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"
        
        # 1. ESearch to retrieve IDs
        search_params = {
            "db": "pubmed",
            "term": query,
            "retmode": "json",
            "retmax": max_results
        }
        
        try:
            response = requests.get(esearch_url, params=search_params, headers=self.headers, timeout=15)
            response.raise_for_status()
            search_data = response.json()
            id_list = search_data.get("esearchresult", {}).get("idlist", [])
        except Exception:
            logger.exception("Error searching PubMed")
            return pd.DataFrame()

        if not id_list:
            logger.warning("No articles found on PubMed for the query: %r", query)
            return pd.DataFrame()

        # 2. EFetch to retrieve MEDLINE text for the IDs
        fetch_params = {
            "db": "pubmed",
            "id": ",".join(id_list),
            "retmode": "text",
            "rettype": "medline"
        }
        
        try:
            fetch_response = requests.post(efetch_url, data=fetch_params, headers=self.headers, timeout=20)
            fetch_response.raise_for_status()
            medline_text = fetch_response.text
        except Exception:
            logger.exception("Error fetching MEDLINE data from PubMed")
            return pd.DataFrame()

        # 3. Save the MEDLINE text to a *system* temporary file so that
        # concurrent API queries cannot race on the same path and so that
        # the file lives in a CWD-independent location.
        fd, temp_file_path = tempfile.mkstemp(suffix=".txt", prefix="pubmed_api_")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(medline_text)
            parsed_records = parse_pubmed_data(temp_file_path)
        finally:
            if os.path.exists(temp_file_path):
                os.remove(temp_file_path)

        # Convert list of dicts to DataFrame
        return pd.DataFrame(parsed_records)
