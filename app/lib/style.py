"""Shared look for every page: navy sidebar and card style."""
import streamlit as st

NAVY = "#0b1f3a"
ACCENT = "#2563eb"

_CSS = f"""
<style>
[data-testid="stSidebar"] {{ background-color: {NAVY}; }}
[data-testid="stSidebar"] * {{ color: #e6edf7 !important; }}
.card {{ border: 1px solid #e5e7eb; border-radius: 10px; padding: 14px 16px; margin-bottom: 12px; background: #ffffff; }}
.card h4 {{ margin: 0 0 6px 0; color: {NAVY}; }}
.card .meta {{ color: #6b7280; font-size: 0.85rem; }}
mark {{ background: #fde68a; padding: 0 2px; }}
</style>
"""


def setup(title):
    """Call first on every page: page config, shared CSS and the page title."""
    st.set_page_config(page_title=f"ArXivPulse - {title}", layout="wide")
    st.markdown(_CSS, unsafe_allow_html=True)
    st.title(title)
