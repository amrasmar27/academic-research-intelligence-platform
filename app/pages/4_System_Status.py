
import json
import html
from pathlib import Path

import streamlit as st

from lib import es, style

style.setup("System Status")

# ==================================================
# COLORS
# ==================================================

NAVY = "#0B1F3A"
NAVY_LIGHT = "#193657"
BLUE = "#2F6FDB"
BLUE_LIGHT = "#E8F0FE"
GREEN = "#087A55"
GREEN_LIGHT = "#E6F5EF"
BG = "#F5F8FC"
WHITE = "#FFFFFF"
LINE = "#E1E8F0"
INK = "#1B2A41"
MUTE = "#718096"
AMBER = "#946200"
AMBER_LIGHT = "#FFF4DF"


# ==================================================
# PAGE STYLE
# ==================================================

st.markdown(f"""
<style>
.stApp {{
    background: {BG};
}}

.block-container {{
    max-width: 1450px;
    padding-top: 1.5rem;
    padding-bottom: 3rem;
}}

h1, h2, h3, h4 {{
    color: {NAVY};
}}

.section {{
    margin-top: 32px;
    margin-bottom: 15px;
}}

.section-title {{
    font-size: 1.28rem;
    font-weight: 750;
    color: {NAVY};
    letter-spacing: -0.4px;
}}

.section-description {{
    color: {MUTE};
    font-size: 0.84rem;
    margin-top: 4px;
}}

.hero {{
    background: linear-gradient(115deg, #0B1F3A 0%, #193657 65%, #254C78 100%);
    padding: 30px 34px;
    border-radius: 17px;
    color: white;
    margin-bottom: 25px;
    position: relative;
    overflow: hidden;
}}

.hero::after {{
    content: "";
    position: absolute;
    width: 230px;
    height: 230px;
    border: 1px solid rgba(255,255,255,0.12);
    border-radius: 50%;
    right: -55px;
    top: -95px;
    box-shadow: 0 0 0 25px rgba(255,255,255,0.025),
                0 0 0 55px rgba(255,255,255,0.02);
}}

.hero-tag {{
    color: #9DBDF5;
    font-size: 0.70rem;
    font-weight: 750;
    letter-spacing: 2px;
}}

.hero h2 {{
    color: white !important;
    font-size: 2.05rem;
    margin: 10px 0 6px 0;
}}

.hero p {{
    color: #CBD7E8;
    font-size: 0.91rem;
    margin: 0;
}}

.hero-bottom {{
    display: flex;
    gap: 9px;
    align-items: center;
    margin-top: 20px;
    color: #D5E3F7;
    font-size: 0.76rem;
}}

.hero-dot {{
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: #53D6A4;
    display: inline-block;
}}

.metric-card {{
    background: {WHITE};
    border: 1px solid {LINE};
    border-radius: 14px;
    padding: 18px 19px;
    min-height: 116px;
    box-shadow: 0 3px 12px rgba(11,31,58,0.025);
}}

.metric-top {{
    display: flex;
    justify-content: space-between;
    align-items: center;
}}

.metric-label {{
    color: {MUTE};
    font-size: 0.78rem;
    font-weight: 600;
}}

.metric-icon {{
    background: {BLUE_LIGHT};
    color: {BLUE};
    border-radius: 8px;
    width: 29px;
    height: 29px;
    display: flex;
    justify-content: center;
    align-items: center;
    font-size: 0.9rem;
}}

.metric-value {{
    color: {GREEN};
    font-size: 1.85rem;
    font-weight: 800;
    margin-top: 10px;
    letter-spacing: -0.8px;
    line-height: 1.15;
}}

.metric-note {{
    color: #66758A;
    font-size: 0.72rem;
    margin-top: 5px;
}}

.panel {{
    background: {WHITE};
    border: 1px solid {LINE};
    border-radius: 15px;
    padding: 20px;
    box-shadow: 0 3px 12px rgba(11,31,58,0.025);
    height: 100%;
}}

.panel-title {{
    color: {NAVY};
    font-size: 0.96rem;
    font-weight: 750;
    margin-bottom: 4px;
}}

.panel-subtitle {{
    color: {MUTE};
    font-size: 0.75rem;
    margin-bottom: 19px;
}}

.bar-row {{
    display: grid;
    grid-template-columns: 105px 1fr 58px;
    gap: 10px;
    align-items: center;
    margin: 13px 0;
}}

.bar-name {{
    color: {INK};
    font-size: 0.76rem;
    font-weight: 600;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}}

.bar-track {{
    height: 9px;
    border-radius: 20px;
    background: #EEF2F7;
    overflow: hidden;
}}

.bar-fill {{
    height: 100%;
    border-radius: 20px;
    background: linear-gradient(90deg, {BLUE}, #70A5F5);
}}

.bar-value {{
    text-align: right;
    color: {NAVY};
    font-size: 0.72rem;
    font-weight: 700;
}}

.year-chart {{
    width: 100%;
    overflow: hidden;
}}

.year-chart svg {{
    width: 100%;
    height: auto;
    display: block;
}}

.legend {{
    display: flex;
    gap: 17px;
    flex-wrap: wrap;
    margin-top: 12px;
}}

.legend-item {{
    display: flex;
    align-items: center;
    gap: 6px;
    color: {MUTE};
    font-size: 0.72rem;
}}

.legend-dot {{
    width: 8px;
    height: 8px;
    border-radius: 50%;
}}

.arch-card {{
    background: {WHITE};
    border: 1px solid {LINE};
    border-radius: 15px;
    padding: 22px;
}}

.arch-flow {{
    display: flex;
    align-items: stretch;
    gap: 8px;
}}

.arch-node {{
    flex: 1;
    min-width: 0;
    background: {BG};
    border: 1px solid {LINE};
    border-radius: 11px;
    padding: 15px 8px;
    text-align: center;
}}

.arch-node.primary {{
    background: {BLUE_LIGHT};
    border-color: #C9DBF8;
}}

.arch-node strong {{
    color: {NAVY};
    display: block;
    font-size: 0.78rem;
}}

.arch-node small {{
    color: {MUTE};
    font-size: 0.66rem;
    display: block;
    margin-top: 6px;
    line-height: 1.4;
}}

.arch-arrow {{
    display: flex;
    align-items: center;
    color: {BLUE};
    font-size: 1.1rem;
    font-weight: 700;
}}

.status-card {{
    background: {WHITE};
    border: 1px solid {LINE};
    border-radius: 13px;
    padding: 17px;
    min-height: 143px;
    box-shadow: 0 3px 12px rgba(11,31,58,0.025);
}}

.status-head {{
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 5px;
}}

.status-icon {{
    width: 33px;
    height: 33px;
    border-radius: 9px;
    display: flex;
    align-items: center;
    justify-content: center;
    background: {BLUE_LIGHT};
    color: {BLUE};
    font-size: 0.9rem;
    font-weight: 800;
}}

.status-pill {{
    border-radius: 20px;
    padding: 5px 9px;
    font-size: 0.61rem;
    font-weight: 750;
    white-space: nowrap;
}}

.status-done {{
    background: #087A55;
    color: #FFFFFF;
}}

.status-pending {{
    background: #946200;
    color: #FFFFFF;
}}

.status-card h4 {{
    color: {NAVY};
    font-size: 0.91rem;
    margin: 12px 0 5px 0;
}}

.status-card p {{
    color: #526278;
    font-size: 0.75rem;
    line-height: 1.5;
    margin: 0;
}}

.live-card {{
    background: #FFFFFF;
    border: 1px solid #D5E0EC;
    border-left: 5px solid #087A55;
    border-radius: 13px;
    padding: 18px;
    min-height: 145px;
    box-shadow: 0 3px 12px rgba(11,31,58,0.05);
}}

.live-label {{
    color: #526278;
    font-size: 0.78rem;
    font-weight: 700;
}}

.live-value {{
    color: #087A55;
    font-size: 1.35rem;
    font-weight: 800;
    margin-top: 12px;
}}

.live-description {{
    color: #43546A;
    font-size: 0.75rem;
    margin-top: 7px;
}}

.split-track {{
    display: flex;
    height: 13px;
    border-radius: 20px;
    overflow: hidden;
    background: #EEF2F7;
    margin: 18px 0;
}}

.split-batch {{
    background: {BLUE};
}}

.split-stream {{
    background: {GREEN};
}}

.split-number {{
    font-size: 1.3rem;
    color: {NAVY};
    font-weight: 800;
}}

.split-label {{
    color: #526278;
    font-size: 0.74rem;
}}

.info-row {{
    display: flex;
    justify-content: space-between;
    gap: 12px;
    border-bottom: 1px solid #EDF1F6;
    padding: 10px 0;
    font-size: 0.77rem;
}}

.info-row:last-child {{
    border-bottom: none;
}}

.info-key {{
    color: #526278;
}}

.info-value {{
    color: {NAVY};
    font-weight: 700;
    text-align: right;
}}

.quality-item {{
    background: {BG};
    border: 1px solid {LINE};
    border-radius: 10px;
    padding: 13px;
    margin-bottom: 9px;
}}

.quality-name {{
    color: #526278;
    font-size: 0.72rem;
    font-weight: 600;
}}

.quality-value {{
    color: {GREEN};
    font-size: 1.2rem;
    font-weight: 800;
    margin-top: 5px;
}}

.footer {{
    text-align: center;
    color: #718096;
    font-size: 0.72rem;
    padding-top: 30px;
}}
</style>
""", unsafe_allow_html=True)


# ==================================================
# HELPERS
# ==================================================

def section(title, description):
    st.markdown(f"""
    <div class="section">
        <div class="section-title">{title}</div>
        <div class="section-description">{description}</div>
    </div>
    """, unsafe_allow_html=True)


def metric(label, value, note, symbol):
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-top">
            <div class="metric-label">{label}</div>
            <div class="metric-icon">{symbol}</div>
        </div>
        <div class="metric-value">{value}</div>
        <div class="metric-note">{note}</div>
    </div>
    """, unsafe_allow_html=True)


def status_card(name, description, status, done, symbol):
    css = "status-done" if done else "status-pending"

    st.markdown(f"""
    <div class="status-card">
        <div class="status-head">
            <div class="status-icon">{symbol}</div>
            <span class="status-pill {css}">{status}</span>
        </div>
        <h4>{name}</h4>
        <p>{description}</p>
    </div>
    """, unsafe_allow_html=True)


def bar_chart(items):
    if not items:
        return

    maximum = max(value for _, value in items) or 1
    content = ""

    for name, value in items:
        width = value / maximum * 100
        safe_name = html.escape(str(name))

        content += f"""
        <div class="bar-row">
            <div class="bar-name">{safe_name}</div>
            <div class="bar-track">
                <div class="bar-fill" style="width:{width:.2f}%"></div>
            </div>
            <div class="bar-value">{value:,}</div>
        </div>
        """

    st.markdown(content, unsafe_allow_html=True)


def yearly_svg(items):
    if not items:
        return

    values = [item["count"] for item in items]
    years = [item["year"] for item in items]

    width = 700
    height = 230
    left = 45
    right = 15
    top = 20
    bottom = 35

    maximum = max(values) or 1
    minimum = 0

    points = []

    for index, value in enumerate(values):
        x = left + index * (width - left - right) / max(len(values) - 1, 1)
        y = top + (maximum - value) / max(maximum - minimum, 1) * (
                height - top - bottom
        )
        points.append((x, y))

    polyline = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
    first_x = points[0][0]
    last_x = points[-1][0]
    base_y = height - bottom

    area = (
            f"{first_x:.1f},{base_y} "
            + polyline
            + f" {last_x:.1f},{base_y}"
    )

    grid = ""

    for i in range(4):
        y = top + i * (height - top - bottom) / 3
        grid += (
            f'<line x1="{left}" y1="{y:.1f}" '
            f'x2="{width-right}" y2="{y:.1f}" '
            f'stroke="#E8EDF4" stroke-dasharray="4 5"/>'
        )

    labels = ""

    for index in range(0, len(years), max(1, len(years) // 5)):
        x = points[index][0]
        labels += (
            f'<text x="{x:.1f}" y="{height-9}" '
            f'text-anchor="middle" font-size="11" fill="{MUTE}">'
            f'{years[index]}</text>'
        )

    last_x_point, last_y_point = points[-1]

    svg = f"""
    <div class="year-chart">
    <svg viewBox="0 0 {width} {height}" xmlns="http://www.w3.org/2000/svg">
        {grid}
        <polygon points="{area}" fill="#2F6FDB" opacity="0.10"/>
        <polyline points="{polyline}" fill="none"
            stroke="#2F6FDB" stroke-width="3"
            stroke-linecap="round" stroke-linejoin="round"/>
        <circle cx="{last_x_point:.1f}" cy="{last_y_point:.1f}"
            r="5" fill="#15966B" stroke="white" stroke-width="2"/>
        {labels}
    </svg>
    </div>
    """

    st.markdown(svg, unsafe_allow_html=True)


# ==================================================
# HEADER
# ==================================================

st.markdown("""
<div class="hero">
    <div class="hero-tag">ARXIVPULSE / MONITORING CENTER</div>
    <h2>System Overview</h2>
    <p>
        Monitor the platform architecture, infrastructure progress
        and research dataset insights.
    </p>
    <div class="hero-bottom">
        <span class="hero-dot"></span>
        Dataset profile available
        &nbsp; • &nbsp;
        Platform implementation overview
    </div>
</div>
""", unsafe_allow_html=True)


# ==================================================
# LIVE SYSTEM STATUS
# ==================================================

section(
    "Live System Status",
    "Live connection checks for the Scala Search API and Elasticsearch."
)

try:
    info = es.health()

    col1, col2, col3 = st.columns(3)

    with col1:
        st.markdown("""
        <div class="live-card">
            <div class="live-label">SCALA SEARCH SERVER</div>
            <div class="live-value">● ONLINE</div>
            <div class="live-description">
                Search API is responding to health requests.
            </div>
        </div>
        """, unsafe_allow_html=True)

    with col2:
        es_status = str(info["elasticsearch"]).upper()
        es_color = "#087A55" if es_status == "UP" else "#946200"

        st.markdown(f"""
        <div class="live-card">
            <div class="live-label">ELASTICSEARCH</div>
            <div class="live-value" style="color:{es_color}">
                ● {html.escape(es_status)}
            </div>
            <div class="live-description">
                Database connection status.
            </div>
        </div>
        """, unsafe_allow_html=True)

    with col3:
        st.markdown(f"""
        <div class="live-card">
            <div class="live-label">INDEXED PAPERS</div>
            <div class="live-value" style="color:#193657">
                {info['papers']:,}
            </div>
            <div class="live-description">
                Total documents currently stored in the papers index.
            </div>
        </div>
        """, unsafe_allow_html=True)

except es.SearchServiceError as error:
    st.markdown(f"""
    <div style="
        background: #FFF4DF;
        border: 1px solid #E8C77A;
        border-left: 5px solid #B7791F;
        border-radius: 12px;
        padding: 16px 20px;
        color: #493510;
        margin-bottom: 15px;
    ">
        <div style="font-weight: 800; font-size: 0.95rem; color: #805500;">
            ● Search Service Offline
        </div>
        <div style="font-size: 0.82rem; margin-top: 7px; color: #493510;">
            {html.escape(str(error))}
        </div>
        <div style="font-size: 0.82rem; margin-top: 7px; color: #493510;">
            Start the Scala API using:
            <code style="color: #193657;">sbt "runMain SearchServer"</code>
        </div>
    </div>
    """, unsafe_allow_html=True)


# ==================================================
# LOAD DATA
# ==================================================

profile_path = (
        Path(__file__).resolve().parents[2]
        / "data" / "output" / "data_profile.json"
)

profile = None

if profile_path.exists():
    try:
        with open(profile_path, "r", encoding="utf-8") as file:
            profile = json.load(file)
    except (OSError, json.JSONDecodeError):
        st.error("Unable to read the dataset profile.")
else:
    st.warning("Data Profile JSON file was not found.")


# ==================================================
# OVERVIEW METRICS
# ==================================================

section(
    "Dataset Overview",
    "A quick summary of the cleaned research dataset."
)

if profile:
    columns = st.columns(4)

    data_metrics = [
        (
            "Total Papers",
            f"{profile['total_papers']:,}",
            "Total research records after cleaning and deduplication.",
            "▤"
        ),
        (
            "Data Fields",
            str(profile["total_columns"]),
            "Number of columns describing each research paper.",
            "▦"
        ),
        (
            "Categories",
            str(profile["categories"]["distinct"]),
            "Number of distinct research categories in the dataset.",
            "◈"
        ),
        (
            "Missing Dates",
            f"{profile['dates']['missing']:,}",
            "Papers without an available submission date.",
            "✓"
        ),
    ]

    for col, item in zip(columns, data_metrics):
        with col:
            metric(*item)


# ==================================================
# ARCHITECTURE
# ==================================================

section(
    "Platform Architecture",
    "The planned data flow from raw papers to the user dashboard."
)

st.markdown("""
<div class="arch-card">
    <div class="arch-flow">
        <div class="arch-node primary">
            <strong>ArXiv Dataset</strong>
            <small>Raw papers</small>
        </div>
        <div class="arch-arrow">→</div>
        <div class="arch-node primary">
            <strong>Scala / Spark</strong>
            <small>Data processing</small>
        </div>
        <div class="arch-arrow">→</div>
        <div class="arch-node">
            <strong>Kafka</strong>
            <small>Message pipeline</small>
        </div>
        <div class="arch-arrow">→</div>
        <div class="arch-node">
            <strong>Streaming</strong>
            <small>Real-time processing</small>
        </div>
        <div class="arch-arrow">→</div>
        <div class="arch-node">
            <strong>Elasticsearch</strong>
            <small>Index and search</small>
        </div>
        <div class="arch-arrow">→</div>
        <div class="arch-node primary">
            <strong>Streamlit</strong>
            <small>User interface</small>
        </div>
    </div>
</div>
""", unsafe_allow_html=True)

st.caption(
    "Architecture overview — this diagram represents the planned platform flow, "
    "not live connection status."
)


# ==================================================
# COMPONENT STATUS
# ==================================================

section(
    "Infrastructure & Components",
    "Implementation progress based on completed code and successful integration tests."
)

components = [
    (
        "Dataset Cleaning",
        "Scala data cleaning, validation and duplicate removal.",
        "IMPLEMENTED",
        True,
        "01"
    ),
    (
        "Data Profile",
        "Dataset statistics generated and exported to JSON.",
        "IMPLEMENTED",
        True,
        "02"
    ),
    (
        "Kafka Producer",
        "Scala producer implementation is available.",
        "IMPLEMENTED",
        True,
        "03"
    ),
    (
        "Kafka Broker",
        "Kafka broker started successfully and accepted producer messages.",
        "IMPLEMENTED",
        True,
        "04"
    ),
    (
        "Structured Streaming",
        "StreamToElastic successfully consumed Kafka messages and indexed them in Elasticsearch.",
        "IMPLEMENTED",
        True,
        "05"
    ),
    (
        "Elasticsearch",
        "Elasticsearch index created, populated and verified through the Count API.",
        "IMPLEMENTED",
        True,
        "06"
    ),
    (
        "BM25 Search",
        "Scala search API tested successfully with text queries and category/year filters.",
        "IMPLEMENTED",
        True,
        "07"
    ),
    (
        "MinHash",
        "Similarity signature generation. Implementation and evaluation still need verification.",
        "TO BE DETERMINED",
        False,
        "08"
    ),
    (
        "LSH",
        "Candidate retrieval for similar papers. Implementation and evaluation still need verification.",
        "TO BE DETERMINED",
        False,
        "09"
    ),
]

for start in range(0, len(components), 3):
    cols = st.columns(3)

    for col, item in zip(cols, components[start:start + 3]):
        with col:
            status_card(*item)

st.caption(
    "IMPLEMENTED means that the component has been implemented and/or "
    "successfully verified in the project tests. It does not necessarily mean "
    "that the service is running continuously."
)


# ==================================================
# DATA ANALYTICS
# ==================================================

if profile:
    section(
        "Research Analytics",
        "Visual insights generated from the cleaned dataset."
    )

    left, right = st.columns(2)

    with left:
        st.markdown("""
        <div class="panel">
            <div class="panel-title">Top Research Categories</div>
            <div class="panel-subtitle">
                The ten most represented categories
            </div>
        """, unsafe_allow_html=True)

        categories = [
            (item["category"], item["count"])
            for item in profile["categories"]["top_10"]
        ]

        bar_chart(categories)

        st.markdown("</div>", unsafe_allow_html=True)

        st.caption(
            "Each bar represents the number of papers associated with a category. "
            "Longer bars indicate more papers. A paper may belong to more than one category."
        )

    with right:
        st.markdown("""
        <div class="panel">
            <div class="panel-title">Publication Timeline</div>
            <div class="panel-subtitle">
                Number of papers by first submission year
            </div>
        """, unsafe_allow_html=True)

        yearly_svg(profile["papers_per_year"])

        st.markdown("""
        <div class="legend">
            <div class="legend-item">
                <span class="legend-dot" style="background:#2F6FDB"></span>
                Papers per year
            </div>
            <div class="legend-item">
                <span class="legend-dot" style="background:#15966B"></span>
                Latest year
            </div>
        </div>
        </div>
        """, unsafe_allow_html=True)

        st.caption(
            "Shows how many papers were first submitted in each year. "
            "It helps identify changes in research publication activity over time."
        )


    # ==================================================
    # BATCH VS STREAMING
    # ==================================================

    section(
        "Data Distribution",
        "How the dataset is divided according to the Batch loading cutoff."
    )

    split = profile["batch_streaming"]

    batch = split["Batch"]
    streaming = split["Streaming"]
    total = batch + streaming

    batch_percent = batch / total * 100 if total else 0
    stream_percent = streaming / total * 100 if total else 0

    st.markdown(
        f"""
        <div class="split-track">
            <div class="split-batch" style="width:{batch_percent:.2f}%"></div>
            <div class="split-stream" style="width:{stream_percent:.2f}%"></div>
        </div>

        <div style="display:flex; justify-content:space-between; gap:20px;">
            <div>
                <div class="split-number">{batch:,}</div>
                <div class="split-label">
                    <span style="color:#2F6FDB">●</span>
                    Batch — {batch_percent:.1f}%
                </div>
            </div>
            <div style="text-align:right">
                <div class="split-number">{streaming:,}</div>
                <div class="split-label">
                    <span style="color:#15966B">●</span>
                    Remaining after Batch cutoff — {stream_percent:.1f}%
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True
    )

    st.info(
        "Batch: papers assigned to the historical Batch loading process. "
        "Remaining after Batch cutoff: papers whose submission dates are after "
        "the cutoff and are therefore eligible for the Streaming pipeline. "
        "This second number does not mean that all these papers have already "
        "been sent to Kafka or processed."
    )


    # ==================================================
    # DATASET DETAILS
    # ==================================================

    section(
        "Dataset Information",
        "Additional details about the research records."
    )

    left, right = st.columns(2)

    with left:
        st.markdown("""
        <div class="panel">
            <div class="panel-title">Submission Dates</div>
            <div class="panel-subtitle">Dataset date range</div>
        """, unsafe_allow_html=True)

        date_info = [
            ("Oldest submission", profile["dates"]["oldest"]),
            ("Latest submission", profile["dates"]["latest"]),
            ("Missing dates", f"{profile['dates']['missing']:,}"),
        ]

        for key, value in date_info:
            st.markdown(f"""
            <div class="info-row">
                <span class="info-key">{html.escape(str(key))}</span>
                <span class="info-value">{html.escape(str(value))}</span>
            </div>
            """, unsafe_allow_html=True)

        st.markdown("</div>", unsafe_allow_html=True)

        st.caption(
            "Oldest and Latest show the earliest and most recent available "
            "first-submission dates. Missing dates counts papers without this information."
        )

    with right:
        st.markdown("""
        <div class="panel">
            <div class="panel-title">Authors Statistics</div>
            <div class="panel-subtitle">Authors per research paper</div>
        """, unsafe_allow_html=True)

        author_info = [
            ("Average authors", f"{profile['authors']['average']:.2f}"),
            ("Minimum authors", f"{profile['authors']['minimum']:,}"),
            ("Maximum authors", f"{profile['authors']['maximum']:,}"),
        ]

        for key, value in author_info:
            st.markdown(f"""
            <div class="info-row">
                <span class="info-key">{key}</span>
                <span class="info-value">{value}</span>
            </div>
            """, unsafe_allow_html=True)

        st.markdown("</div>", unsafe_allow_html=True)

        st.caption(
            "Average authors is the mean number of authors per paper. "
            "Minimum and Maximum show the smallest and largest author counts "
            "found in a single paper."
        )


    # ==================================================
    # DATA QUALITY
    # ==================================================

    section(
        "Data Quality",
        "Missing-value checks for essential dataset fields."
    )

    quality = profile["data_quality"]
    cols = st.columns(3)

    for col, (field, missing) in zip(cols, quality.items()):
        with col:
            st.markdown(f"""
            <div class="quality-item">
                <div class="quality-name">
                    {html.escape(field.replace("_", " ").title())}
                </div>
                <div class="quality-value">{missing:,}</div>
            </div>
            """, unsafe_allow_html=True)

    st.caption(
        "Each number represents how many records have a missing value "
        "in that field. A value of 0 means that all records contain that field. "
        "These checks help assess the completeness of essential dataset information."
    )


# ==================================================
# FOOTER
# ==================================================

st.markdown("""
<div class="footer">
    ARXIVPULSE &nbsp; • &nbsp; SYSTEM MONITORING DASHBOARD
    <br><br>
    Big Data Engineering & Information Retrieval Project
</div>
""", unsafe_allow_html=True)
