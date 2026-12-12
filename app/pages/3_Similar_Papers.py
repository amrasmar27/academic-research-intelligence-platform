import html

import streamlit as st

from lib import es, style

DISCOVER_PAGE = "pages/1_Discover_and_Search.py"

style.setup("Similar Papers")


def open_details(paper_id):
    st.session_state["details_id"] = paper_id
    st.switch_page(DISCOVER_PAGE)


def lookup_paper(paper_id):
    try:
        return es.get_paper(paper_id)
    except es.SearchServiceError:
        return None


def show_neighbor(neighbor, paper):
    with st.container(border=True):
        title = paper["title"] if paper else neighbor["neighbor_id"]
        st.markdown(f'<div class="paper-title">{neighbor["rank"]}. {html.escape(title)}</div>',
                    unsafe_allow_html=True)
        meta = f'{html.escape(paper["authors"])} · {paper["year"]} · ' if paper else ""
        st.markdown(f'<div class="meta">{meta}arXiv:{html.escape(neighbor["neighbor_id"])}</div>',
                    unsafe_allow_html=True)
        tags, score, details, link = st.columns([4, 2, 1.2, 1.5])
        if paper:
            tags.markdown(style.chips(paper.get("categories", [])), unsafe_allow_html=True)
        score.caption(f"Similarity {neighbor['similarity']:.4f}")
        if details.button("Details", key=f"similar_details_{neighbor['neighbor_id']}"):
            open_details(neighbor["neighbor_id"])
        link.link_button("arXiv abstract", f"https://arxiv.org/abs/{neighbor['neighbor_id']}")


selected = st.session_state.get(es.SELECTED_PAPER_KEY)

if not selected:
    st.info("No paper selected. Open a paper in Discover and Search, then click Find similar papers.")
    if st.button("Go to Discover and Search"):
        st.switch_page(DISCOVER_PAGE)
    st.stop()

if st.button("< Back to paper details"):
    open_details(selected)

backend_error = None
with st.spinner("Loading similar papers..."):
    selected_paper = lookup_paper(selected)
    try:
        result = es.similar(selected)
    except es.SearchServiceError as error:
        result = {}
        backend_error = str(error)
    neighbors = result.get("neighbors", [])
    neighbor_papers = [lookup_paper(n["neighbor_id"]) for n in neighbors]

full_corpus = result.get("mode") == "full_corpus"
indexed_papers = result.get("indexed_papers", 0)

heading = selected_paper["title"] if selected_paper else selected
st.markdown(f'<h3 class="serif">{html.escape(heading)}</h3>', unsafe_allow_html=True)
st.markdown(f'<div class="meta">arXiv:{html.escape(selected)}</div>', unsafe_allow_html=True)

if backend_error:
    st.error(f"Similar papers are not available right now. {backend_error}")
    st.stop()

if not neighbors:
    if full_corpus and not result.get("indexed", False):
        st.info(f"This paper is not in the full-corpus similarity index ({indexed_papers:,} papers). "
                "Either it is not in the cleaned dataset, or its title and abstract give no usable "
                "two-word shingles.")
    elif full_corpus:
        st.info(f"No similar papers found in the full-corpus index ({indexed_papers:,} papers). "
                "Candidates come from MinHash LSH buckets in the same archive, so a paper can have none.")
    else:
        st.info("No precomputed similar papers for this paper. The similar papers results cover a "
                "50,000-paper sample, so this does not mean the paper is missing from the dataset.")
    st.stop()

if full_corpus:
    st.caption(f"Top {len(neighbors)} similar papers by Exact Jaccard similarity of title and abstract, "
               f"scored among MinHash LSH candidates from the same archive. Full-corpus index: "
               f"{indexed_papers:,} papers. LSH is approximate: not every paper is compared.")
    skipped = result.get("lookup", {}).get("skipped_buckets", 0)
    if skipped:
        st.caption(f"{skipped} very large LSH bucket(s) were skipped for this paper to keep the lookup fast.")
else:
    st.caption(f"Top {len(neighbors)} similar papers by Jaccard similarity of title and abstract, "
               "precomputed from a 50,000-paper sample. Only papers from the same archive are compared.")
for neighbor, paper in zip(neighbors, neighbor_papers):
    show_neighbor(neighbor, paper)
