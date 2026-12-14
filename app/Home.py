
import streamlit as st

from lib import es, style

style.setup("ArXivPulse")

st.markdown("""
<style>
.hero {
    padding: 42px 36px;
    border-radius: 18px;
    background: linear-gradient(120deg, #14213d, #263f68, #315b82);
    color: white;
    margin: 12px 0 28px 0;
}
.hero-label {
    color: #a9c7e8;
    font-size: 13px;
    font-weight: 600;
    letter-spacing: 2px;
    text-transform: uppercase;
}
.hero h1 {
    color: white;
    font-size: 42px;
    margin: 12px 0;
    font-weight: 750;
}
.hero p {
    color: #d8e5f2;
    font-size: 17px;
    max-width: 650px;
    line-height: 1.7;
    margin-bottom: 0;
}
.section-title {
    font-size: 21px;
    font-weight: 650;
    margin-bottom: 8px;
}
.feature-card {
    background: rgba(128, 128, 128, 0.07);
    border: 1px solid rgba(128, 128, 128, 0.18);
    border-radius: 13px;
    padding: 20px;
    min-height: 145px;
}
.feature-icon {
    font-size: 25px;
    margin-bottom: 12px;
}
.feature-card h3 {
    font-size: 17px;
    margin: 0 0 7px 0;
}
.feature-card p {
    font-size: 13px;
    opacity: 0.75;
    line-height: 1.6;
    margin: 0;
}
.footer {
    text-align: center;
    opacity: 0.55;
    font-size: 12px;
    padding: 25px 0 8px 0;
}
</style>

<div class="hero">
    <div class="hero-label">Academic Research Intelligence</div>
    <h1>ArXivPulse</h1>
    <p>
        Explore millions of research papers, discover emerging trends,
        and uncover connections between scientific publications —
        all in one platform.
    </p>
</div>
""", unsafe_allow_html=True)

st.markdown('<div class="section-title">Explore the platform</div>',
            unsafe_allow_html=True)

col1, col2, col3 = st.columns(3)

with col1:
    st.markdown("""
    <div class="feature-card">
        <div class="feature-icon">🔎</div>
        <h3>Discover & Search</h3>
        <p>Search academic papers and explore relevant research publications.</p>
    </div>
    """, unsafe_allow_html=True)

with col2:
    st.markdown("""
    <div class="feature-card">
        <div class="feature-icon">📈</div>
        <h3>Research Trends</h3>
        <p>Explore research activity, growing categories, and emerging topics.</p>
    </div>
    """, unsafe_allow_html=True)

with col3:
    st.markdown("""
    <div class="feature-card">
        <div class="feature-icon">🧩</div>
        <h3>Similar Papers</h3>
        <p>Find related research papers through document similarity.</p>
    </div>
    """, unsafe_allow_html=True)

st.markdown("---")

st.markdown("### System connection")

try:
    info = es.health()

    st.success(
        f"All systems operational · "
        f"{info['papers']:,} papers indexed"
    )

except es.SearchServiceError as error:
    st.warning(f"Search service is currently unavailable: {error}")

st.markdown("""
<div class="footer">
    ArXivPulse · Academic Research Intelligence Platform
</div>
""", unsafe_allow_html=True)
