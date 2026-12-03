import streamlit as st

from lib import es, style

style.setup("ArXivPulse")
st.write("Academic research paper search and intelligence platform.")
st.write("Use the sidebar to open a page.")

# Quick check that the search service and Elasticsearch are reachable.
try:
    info = es.health()
    st.success(f"Search service is up. Elasticsearch: {info['elasticsearch']}, papers indexed: {info['papers']:,}")
except es.SearchServiceError as error:
    st.warning(str(error))
