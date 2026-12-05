"""Shared look for every page: navy sidebar, hero band, cards and chips (same design as arxivpulse.html)."""
import html

import streamlit as st

NAVY = "#0b1f3a"
NAVY2 = "#1b3358"
BLUE = "#2f6fdb"
PALE = "#e8f0fe"
LINE = "#d9e2ef"
MUTE = "#5b6b82"

_CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500&family=Source+Serif+4:wght@400;600&display=swap');
[data-testid="stSidebar"] {{ background-color: {NAVY}; }}
[data-testid="stSidebar"] * {{ color: #e6edf7 !important; }}
.serif {{ font-family: 'Source Serif 4', Georgia, serif; }}
.hero {{ background: {NAVY}; color: #ffffff; padding: 28px 32px; border-radius: 12px; margin-bottom: 14px; }}
.hero h1 {{ margin: 0 0 4px 0; font-size: 2.1rem; font-weight: 600; color: #ffffff; font-family: 'Source Serif 4', Georgia, serif; }}
.hero p {{ margin: 0; color: #b8c6dd; }}
.card {{ border: 1px solid {LINE}; border-radius: 10px; padding: 14px 16px; margin-bottom: 12px; background: #ffffff; }}
.card h4 {{ margin: 0 0 6px 0; color: {NAVY}; }}
.card .meta, .meta {{ color: {MUTE}; font-size: 0.85rem; }}
.paper-title {{ font-family: 'Source Serif 4', Georgia, serif; font-size: 1.15rem; font-weight: 600; color: {NAVY}; margin: 0 0 2px 0; }}
.abs {{ color: #33445e; margin: 6px 0; }}
.chip {{ display: inline-block; background: {PALE}; color: {NAVY}; border-radius: 12px; padding: 1px 9px; font-size: 0.75rem; margin-right: 4px; }}
mark {{ background: {PALE}; color: {NAVY}; padding: 0 2px; }}
</style>
"""


def setup(title, subtitle=None, hero=False):
    """Call first on every page. hero=True draws the navy title band; otherwise a plain title."""
    st.set_page_config(page_title=f"ArXivPulse - {title}", layout="wide")
    st.markdown(_CSS, unsafe_allow_html=True)
    if hero:
        sub = f"<p>{html.escape(subtitle)}</p>" if subtitle else ""
        st.markdown(f'<div class="hero"><h1>{html.escape(title)}</h1>{sub}</div>', unsafe_allow_html=True)
    else:
        st.title(title)


def chips(values):
    """HTML for a row of small category tags."""
    return "".join(f'<span class="chip">{html.escape(str(v))}</span>' for v in values)
