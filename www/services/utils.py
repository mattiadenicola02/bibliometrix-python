"""
Shared utilities and constants for the Bibliometrix dashboard.

This module is a *grab-bag* used by virtually every other module in
:mod:`www.services`. It is intentionally heavy on imports because
re-importing them in each dependant module would slow application
startup. Its actual public surface is small:

- :data:`columns` — the canonical column order for the WoS-style
  DataFrame consumed by the dashboard.
- :data:`ICONS` — a registry of pre-built FontAwesome icon objects,
  centralised here so the rest of the UI can refer to icons by short
  semantic keys (``"home"``, ``"filters"``, …) instead of repeating the
  literal FA names.
- :func:`empty_plot` — a Plotly placeholder used while waiting for the
  user to click *Run*.
"""

import os
import io
import re
import ast
import time
import json
import time
import math
import prince
import random
import requests
import tempfile
import requests
import functools 
import numpy as np
import pandas as pd
import igraph as ig
import faicons as fa
import networkx as nx
try:
    import geopandas as gpd
except ImportError:
    gpd = None
import plotly.express as px
import matplotlib.pyplot as plt
import plotly.graph_objects as go
import plotly.figure_factory as ff
import matplotlib.colors as mcolors
import scipy.cluster.hierarchy as sch

from prince import CA
from PIL import Image
from prince import MCA
from numpy import triu
from io import StringIO
from scipy import stats
from pathlib import Path
from matplotlib import cm
from shiny.express import ui
from functools import partial
from datetime import datetime
from shiny.types import FileInfo
from pyvis.network import Network
from sklearn.cluster import KMeans
from plotly.colors import n_colors
from shiny import reactive, render
from scipy.spatial import ConvexHull
from nltk.stem import SnowballStemmer
from itables import JavascriptFunction
from plotly.subplots import make_subplots
from itables.shiny import DT, init_itables
from sklearn.manifold import MDS as SK_MDS
from collections import Counter, defaultdict
from scipy.cluster.hierarchy import fcluster
from openpyxl import load_workbook, Workbook
from openpyxl.utils import get_column_letter
from bibtexparser.bparser import BibTexParser
from sklearn.preprocessing import MinMaxScaler
from sklearn.decomposition import TruncatedSVD
from sklearn.preprocessing import StandardScaler
from scipy.sparse import lil_matrix, csr_matrix
from nltk.corpus import stopwords as nltk_stopwords
from openpyxl.drawing.image import Image as XLImage
from scipy.spatial.distance import pdist, squareform
from sklearn.metrics.pairwise import cosine_similarity
from matplotlib.colors import to_hex, to_rgba, Normalize
from typing import Dict, List, Optional, Sequence, Union
from openpyxl.worksheet.table import Table, TableStyleInfo
from sklearn.feature_extraction.text import CountVectorizer
from scipy.cluster.hierarchy import dendrogram, linkage, fcluster
from networkx.algorithms.community import greedy_modularity_communities


def _ensure_nltk_resources():
    """
    Make sure the NLTK corpora used by the text-analysis tabs are present.

    The term-extraction code (Most Frequent Words, Word Cloud, Tree Map, Word
    Frequency, Trend Topics, Thematic Map/Evolution) relies on ``stopwords``
    and ``wordnet``. These are data files that ``pip install nltk`` does NOT
    download, so on a fresh environment those tabs would crash with
    ``LookupError: Resource 'stopwords' not found``.

    This bootstrap downloads any missing resource once, quietly, at import
    time. It is a no-op when the corpora are already cached, and it fails
    softly (a warning, never a crash) if the machine is offline — the affected
    tabs simply behave as before until the data is available.
    """
    import nltk

    resources = {
        "corpora/stopwords": "stopwords",
        "corpora/wordnet": "wordnet",
        "corpora/omw-1.4": "omw-1.4",
        "tokenizers/punkt": "punkt",
    }
    import os
    import zipfile

    for path, pkg in resources.items():
        try:
            nltk.data.find(path)
            continue
        except LookupError:
            pass
        try:
            nltk.download(pkg, quiet=True)
            # Some environments leave the resource as a downloaded ".zip" that
            # nltk.data.find cannot see. Unzip it in place if needed.
            try:
                nltk.data.find(path)
            except LookupError:
                category = path.split("/")[0]  # e.g. "corpora" / "tokenizers"
                for base in nltk.data.path:
                    zip_path = os.path.join(base, category, pkg + ".zip")
                    if os.path.exists(zip_path):
                        with zipfile.ZipFile(zip_path) as zf:
                            zf.extractall(os.path.join(base, category))
                        break
        except Exception as exc:  # offline / network error: don't block startup
            import warnings
            warnings.warn(f"Could not download NLTK resource '{pkg}': {exc}")


# Download NLTK data the first time the package is imported, so the text-mining
# tabs work out of the box on any machine without a manual setup step.
_ensure_nltk_resources()


columns = ['AB', 'AF', 'AU', 'AU1_UN', 'AU_UN', 'BP', 'C1', 'CR', 'DB', 'DE',
           'DI', 'DT', 'EM', 'EP', 'FU', 'FX', 'ID', 'IS', 'JI', 'LA', 'OA', 
           'OI', 'PMID', 'PU', 'PY', 'RP', 'SC', 'SN', 'SO', 'SR', 'TC', 'TI', 
           'UT', 'VL']


ICONS = {
    "mail": fa.icon_svg("envelope", "solid"),
    "mail_colored": fa.icon_svg("envelope", "solid", fill="#5567BB"),
    "mail_open": fa.icon_svg("envelope-open", "solid"),
    "api": fa.icon_svg("plug", "solid"),
    "api_colored": fa.icon_svg("plug", "solid", fill="#5567BB"),
    "merge": fa.icon_svg("code-merge", "solid"),
    "merge_colored": fa.icon_svg("code-merge", "solid", fill="#5567BB"),
    "question": fa.icon_svg("question", "solid"),
    "question_colored": fa.icon_svg("question", "solid", fill="#5567BB"),
    "donate": fa.icon_svg("circle-dollar-to-slot", "solid"),
    "donate_colored": fa.icon_svg("circle-dollar-to-slot", "solid", fill="#5567BB"),
    "credits": fa.icon_svg("coins", "solid"),
    "credits_colored": fa.icon_svg("coins", "solid", fill="#5567BB"),
    "play": fa.icon_svg("play", "solid"),
    "play_colored": fa.icon_svg("play", "solid", fill="#5567BB"),
    "database": fa.icon_svg("database", "solid"),
    "database_colored": fa.icon_svg("database", "solid", fill="#5567BB"),
    "info": fa.icon_svg("info", "solid"),
    "info_colored": fa.icon_svg("info", "solid", fill="#5567BB"),
    "download": fa.icon_svg("download", "solid"),
    "download_colored": fa.icon_svg("download", "solid", fill="#5567BB"),
    "book": fa.icon_svg("book", "solid"),
    "book_colored": fa.icon_svg("book", "solid", fill="#5567BB"),
    "timespan": fa.icon_svg("calendar", "solid"),
    "timespan_colored": fa.icon_svg("calendar", "solid", fill="#5567BB"),
    "sources": fa.icon_svg("book-open", "solid"),
    "sources_colored": fa.icon_svg("book-open", "solid", fill="#5567BB"),
    "documents": fa.icon_svg("file", "solid"),
    "documents_colored": fa.icon_svg("file", "solid", fill="#5567BB"),
    "annual_growth_rate": fa.icon_svg("chart-line", "solid"),
    "annual_growth_rate_colored": fa.icon_svg("chart-line", "solid", fill="#5567BB"),
    "authors": fa.icon_svg("user", "solid"),
    "authors_colored": fa.icon_svg("user", "solid", fill="#5567BB"),
    "authors_single_authored_docs": fa.icon_svg("pen-fancy", "solid"),
    "authors_single_authored_docs_colored": fa.icon_svg("pen-fancy", "solid", fill="#5567BB"),
    "international_co_authorship": fa.icon_svg("globe", "solid"),
    "international_co_authorship_colored": fa.icon_svg("globe", "solid", fill="#5567BB"),
    "co_authors_per_doc": fa.icon_svg("users", "solid"),
    "co_authors_per_doc_colored": fa.icon_svg("users", "solid", fill="#5567BB"),
    "authors_keywords_de": fa.icon_svg("key", "solid"),
    "authors_keywords_de_colored": fa.icon_svg("key", "solid", fill="#5567BB"),
    "references": fa.icon_svg("book", "solid"),
    "references_colored": fa.icon_svg("book", "solid", fill="#5567BB"),
    "document_average_age": fa.icon_svg("hourglass-half", "solid"),
    "document_average_age_colored": fa.icon_svg("hourglass-half", "solid", fill="#5567BB"),
    "average_citations_per_doc": fa.icon_svg("quote-right", "solid"),
    "average_citations_per_doc_colored": fa.icon_svg("quote-right", "solid", fill="#5567BB"),
    "home": fa.icon_svg("house", "solid"),
    "home_colored": fa.icon_svg("house", "solid", fill="#5567BB"),
    "data": fa.icon_svg("file-export", "solid"),
    "data_colored": fa.icon_svg("file-export", "solid", fill="#5567BB"),
    "filters": fa.icon_svg("filter", "solid"),
    "filters_colored": fa.icon_svg("filter", "solid", fill="#5567BB"),
    "overview": fa.icon_svg("table-cells", "solid"),
    "overview_colored": fa.icon_svg("table-cells", "solid", fill="#5567BB"),
    "clustering": fa.icon_svg("share-nodes", "solid"),
    "clustering_colored": fa.icon_svg("share-nodes", "solid", fill="#5567BB"),
    "conceptual_structure": fa.icon_svg("sitemap", "solid"),
    "conceptual_structure_colored": fa.icon_svg("sitemap", "solid", fill="#5567BB"),
    "intellectual_structure": fa.icon_svg("gem", "solid"),
    "intellectual_structure_colored": fa.icon_svg("gem", "solid", fill="#5567BB"),
    "social_structure": fa.icon_svg("users", "solid"),
    "social_structure_colored": fa.icon_svg("users", "solid", fill="#5567BB"),
    "report": fa.icon_svg("file-lines", "solid"),
    "report_colored": fa.icon_svg("file-lines", "solid", fill="#5567BB"),
    "settings": fa.icon_svg("gear", "solid"),
    "settings_colored": fa.icon_svg("gear", "solid", fill="#5567BB"),
    "plus": fa.icon_svg("plus", "solid"),
    "minus": fa.icon_svg("minus", "solid"),
    "delete": fa.icon_svg("trash", "solid"),
    "github": fa.icon_svg("github", "brands"),
    "save": fa.icon_svg("floppy-disk", "solid"),
}


def empty_plot(message: str = "Click RUN to generate analysis") -> "go.Figure":
    """
    Create an empty Plotly figure that displays a centred message.

    The figure is used as a placeholder inside every analysis tab while
    the dashboard waits for the user to load data and press *Run*. The
    axes are hidden, the background is transparent, and the message is
    centred so the placeholder blends with the surrounding card layout.

    Args:
        message: Text rendered at the centre of the empty plot.
            Defaults to a Run hint.

    Returns:
        A :class:`plotly.graph_objects.Figure` with no traces, hidden
        axes, and a single centred annotation.
    """
    fig = go.Figure()
    
    # Add a text annotation in the center
    fig.add_annotation(
        x=0.5,
        y=0.5,
        xref="paper",
        yref="paper",
        text=message,
        showarrow=False,
        font=dict(size=20, color="gray", family="Arial"),
        xanchor="center",
        yanchor="middle",
        align="center"
    )
    
    # Set layout with minimal margins and proper sizing
    fig.update_layout(
        xaxis=dict(
            showgrid=False,
            showticklabels=False,
            zeroline=False,
            visible=False
        ),
        yaxis=dict(
            showgrid=False,
            showticklabels=False,
            zeroline=False,
            visible=False
        ),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=0, r=0, t=0, b=0),
        showlegend=False,
        height=400,
        autosize=True
    )

    return fig


def normalize_dashboard_types(df: "pd.DataFrame") -> "pd.DataFrame":
    """
    Coerce contract-numeric columns to numeric dtypes at the dashboard boundary.

    The source-agnostic ETL emits ``PY`` (publication year) as a 4-digit
    *string* and the dashboard rebuilds its working DataFrame via
    :func:`pandas.read_json` / :func:`pandas.read_excel`. When some records
    have a missing year (common for Scopus, PubMed, Dimensions, …) the empty
    string poisons pandas' automatic numeric inference, so the whole ``PY``
    column stays ``object``/``str``. Every analysis function that does year
    arithmetic (``Min_Year``/``Max_Year``, CAGR, *Average citations per year*,
    the *Filters* tab, *Most cited documents*, …) then fails with
    ``unsupported operand type(s) for -: 'str' and 'str'``.

    This helper is applied once, the moment any DataFrame enters the
    dashboard's reactive store, so every downstream tab sees the same numeric
    contract regardless of the original database:

    - ``PY`` → nullable ``Int64`` (years stay integers; missing years become
      ``<NA>`` instead of a year-breaking ``0``, and arithmetic / ``min`` /
      ``max`` / ``groupby`` all skip them).
    - ``TC`` → numeric (citation counts), with missing values imputed to ``0``.

    Absent columns are ignored, so non-WoS schemas and the sample/Excel inputs
    are handled safely.

    Args:
        df: The DataFrame just loaded into the dashboard (from JSON, Excel or
            the live API path).

    Returns:
        The same DataFrame with ``PY``/``TC`` normalised. The input is mutated
        in place and also returned for convenient chaining.
    """
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return df
    if "PY" in df.columns:
        df["PY"] = pd.to_numeric(df["PY"], errors="coerce").astype("Int64")
    if "TC" in df.columns:
        df["TC"] = pd.to_numeric(df["TC"], errors="coerce").fillna(0)
    return df