import html

import streamlit as st

from lib import es, style

PAGE_SIZE = 20
SORTS = {"Relevance": "relevance", "Newest": "newest", "Oldest": "oldest"}
FIELDS = {"All fields": "all", "Title": "title", "Abstract": "abstract", "Author": "author", "arXiv ID": "id"}

style.setup("Discover Research", "Search millions of arXiv papers with BM25 full-text search.", hero=True)


def show_error(error):
    st.error(str(error))
    st.stop()


def reset_page():
    st.session_state["page"] = 1


# ---------- Paper Details view ----------
def show_details(paper_id):
    try:
        paper = es.get_paper(paper_id)
    except es.SearchServiceError as error:
        show_error(error)

    if st.button("< Back to results"):
        st.session_state["details_id"] = None
        st.rerun()

    st.markdown(f'<h2 class="serif">{html.escape(paper["title"])}</h2>', unsafe_allow_html=True)
    st.markdown(
        f'<div class="meta">{html.escape(paper["authors"])} · {paper["year"]} · arXiv:{paper["id"]}</div>',
        unsafe_allow_html=True)
    st.markdown(style.chips(paper.get("categories", [])), unsafe_allow_html=True)

    st.subheader("Abstract")
    st.write(paper["abstract"])

    st.subheader("Versions")
    st.table([{"Version": v["version"], "Date": v["created"]} for v in paper.get("versions", [])])

    left, mid, right, _ = st.columns([1.3, 1, 1, 4])
    if left.button("Find similar papers", type="primary"):
        st.session_state[es.SELECTED_PAPER_KEY] = paper["id"]
        st.switch_page("pages/3_Similar_Papers.py")
    mid.link_button("arXiv abstract", f"https://arxiv.org/abs/{paper['id']}")
    right.link_button("PDF", f"https://arxiv.org/pdf/{paper['id']}")
    if paper.get("doi"):
        st.markdown(f"DOI: [{paper['doi']}](https://doi.org/{paper['doi']})")
    st.caption("This dataset contains metadata and abstracts only, not full-text content.")


# ---------- Result card ----------
def show_card(paper, with_score):
    with st.container(border=True):
        st.markdown(f'<div class="paper-title">{paper["title_html"]}</div>', unsafe_allow_html=True)
        st.markdown(
            f'<div class="meta">{html.escape(paper["authors"])} · {paper["year"]}</div>',
            unsafe_allow_html=True)
        st.markdown(f'<div class="abs">{paper["snippet_html"]}</div>', unsafe_allow_html=True)
        tags, score, button = st.columns([5, 2, 1.2])
        tags.markdown(style.chips(paper.get("categories", [])), unsafe_allow_html=True)
        if with_score and paper.get("score") is not None:
            score.caption(f"BM25 score {paper['score']:.1f}")
        if button.button("Details", key=f"details_{paper['id']}"):
            st.session_state["details_id"] = paper["id"]
            st.rerun()


# ---------- Page ----------
st.session_state.setdefault("page", 1)
st.session_state.setdefault("details_id", None)

if st.session_state["details_id"]:
    show_details(st.session_state["details_id"])
    st.stop()

with st.form("search_form", border=False):
    box, submit = st.columns([6, 1])
    query = box.text_input("Search", key="query", label_visibility="collapsed",
                           placeholder="Search by title, abstract, author or arXiv ID")
    submit.form_submit_button("Search", type="primary", on_click=reset_page, use_container_width=True)

try:
    top_categories = es.categories(30)
    bounds = es.years()
except es.SearchServiceError as error:
    show_error(error)

col_field, col_cat, col_from, col_to, col_sort = st.columns([1.5, 3, 1, 1, 1.5])
field = FIELDS[col_field.selectbox("Search in", list(FIELDS), key="field", on_change=reset_page)]
chosen = col_cat.multiselect("Categories", [c["category"] for c in top_categories],
                             key="cats", on_change=reset_page,
                             format_func=lambda c: f"{c} ({next(x['count'] for x in top_categories if x['category'] == c):,})")
year_from = col_from.number_input("From year", bounds["min"], bounds["max"], bounds["min"], key="year_from", on_change=reset_page)
year_to = col_to.number_input("To year", bounds["min"], bounds["max"], bounds["max"], key="year_to", on_change=reset_page)
sort = SORTS[col_sort.selectbox("Sort by", list(SORTS), key="sort", on_change=reset_page)]

year_filtered = (year_from, year_to) != (bounds["min"], bounds["max"])
searching = bool(query.strip()) or bool(chosen) or year_filtered

if not searching:
    # Home view: category tiles and the most recent papers
    st.subheader("Explore categories")
    tiles = st.columns(4)
    for i, item in enumerate(top_categories[:8]):
        tiles[i % 4].markdown(
            f'<div class="card"><b>{html.escape(item["category"])}</b><br>'
            f'<span class="meta">{item["count"]:,} papers</span></div>', unsafe_allow_html=True)
    st.subheader("Recent papers")
    try:
        recent = es.recent(10)
    except es.SearchServiceError as error:
        show_error(error)
    for paper in recent["results"]:
        show_card(paper, with_score=False)
    st.stop()

try:
    data = es.search(query.strip(), ",".join(chosen), year_from, year_to, sort,
                     st.session_state["page"], PAGE_SIZE, field)
except es.SearchServiceError as error:
    show_error(error)

pages = max(1, -(-min(data["total"], 10000) // PAGE_SIZE))
st.subheader("Search results")
st.caption(f"{data['total']:,} papers found in {data['took_ms']} ms")

if not data["results"]:
    st.info("No papers match your search. Try other words or remove a filter.")
for paper in data["results"]:
    show_card(paper, with_score=bool(query.strip()))

prev_col, label, next_col = st.columns([1, 3, 1])
if prev_col.button("Previous", disabled=st.session_state["page"] <= 1):
    st.session_state["page"] -= 1
    st.rerun()
label.markdown(f"<div style='text-align:center' class='meta'>Page {st.session_state['page']} of {pages}</div>",
               unsafe_allow_html=True)
if next_col.button("Next", disabled=st.session_state["page"] >= pages):
    st.session_state["page"] += 1
    st.rerun()
