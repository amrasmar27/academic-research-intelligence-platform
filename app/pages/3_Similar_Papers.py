import streamlit as st

from lib import es, style

style.setup("Similar Papers")
# Owner: Fathi. The Details view of the Discover page puts a paper id in
# st.session_state[es.SELECTED_PAPER_KEY]; read it here to show its similar papers.
selected = st.session_state.get(es.SELECTED_PAPER_KEY)
st.info(f"Selected paper: {selected}" if selected else "Under construction.")
