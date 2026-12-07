"""Shared client for the Streamlit pages.

The pages never talk to Elasticsearch directly. They call the Scala search
service (SearchServer, see docs/search-api.md) and get JSON back.
"""
import os

import requests
import streamlit as st

BASE_URL = os.environ.get("SEARCH_SERVICE_URL", "http://localhost:8080")

# Session key used to pass a paper from the Details view to the Similar Papers page.
SELECTED_PAPER_KEY = "selected_paper_id"


class SearchServiceError(Exception):
    """The search service is down or answered with an error."""


def _get(path, params=None):
    try:
        reply = requests.get(BASE_URL + path, params=params, timeout=15)
        data = reply.json()
    except requests.exceptions.RequestException:
        raise SearchServiceError(
            "Search service is not running. Start it with: sbt \"runMain SearchServer\"")
    if reply.status_code != 200:
        raise SearchServiceError(data.get("error", f"HTTP {reply.status_code}"))
    return data


# Results are cached for a minute so a page does not hit the service on every click.
@st.cache_data(ttl=60, show_spinner=False)
def search(q="", categories="", year_from=None, year_to=None, sort="relevance", page=1, size=20, field="all"):
    params = {"q": q, "categories": categories, "sort": sort, "page": page, "size": size,
              "year_from": year_from, "year_to": year_to, "field": field}
    return _get("/search", {k: v for k, v in params.items() if v not in (None, "")})


@st.cache_data(ttl=300, show_spinner=False)
def get_paper(paper_id):
    return _get("/paper", {"id": paper_id})


@st.cache_data(ttl=300, show_spinner=False)
def similar(paper_id):
    return _get("/similar", {"id": paper_id})


@st.cache_data(ttl=60, show_spinner=False)
def recent(limit=10, category=""):
    return _get("/recent", {"limit": limit, "category": category} if category else {"limit": limit})


@st.cache_data(ttl=300, show_spinner=False)
def categories(limit=12):
    return _get("/categories", {"limit": limit})["categories"]


@st.cache_data(ttl=300, show_spinner=False)
def years():
    return _get("/years")


# Not cached: the Status page needs the live answer.
def health():
    return _get("/health")
