# Streaming Series Breakout Detection Dashboard
# Deploy in Snowflake: Projects → Streamlit → + Streamlit App

import streamlit as st
from snowflake.snowpark.context import get_active_session

# ============================================================
# CONNECTION
# ============================================================
session = get_active_session()

# ============================================================
# PAGE CONFIG
# ============================================================
st.set_page_config(
    page_title="Streaming Breakout Radar",
    page_icon="📡",
    layout="wide"
)

st.title("📡 Streaming Series Breakout Detection")
st.caption("Real-time momentum scoring across Reddit, Wikipedia, YouTube & TMDB")

# ============================================================
# SIDEBAR - NAVIGATION
# ============================================================
page = st.sidebar.radio(
    "Dashboard",
    ["🔥 Breakout Radar", "📊 Platform Comparison", "📈 Trend Signals", "⚡ Spike Detection", "💬 Sentiment Analysis"]
)

# ============================================================
# PAGE 1: BREAKOUT RADAR
# ============================================================
if page == "🔥 Breakout Radar":
    st.header("🔥 Breakout Radar")
    st.markdown("Shows ranked by composite momentum score — #1 is the hottest breakout right now.")

    # Top metrics
    col1, col2, col3, col4 = st.columns(4)

    total_shows = session.sql("SELECT COUNT(*) FROM DBT_VR_GOLD.SHOW_MOMENTUM_SCORE").collect()[0][0]
    breakout_count = session.sql("SELECT COUNT(*) FROM DBT_VR_GOLD.SHOW_MOMENTUM_SCORE WHERE IS_BREAKOUT = TRUE").collect()[0][0]
    avg_momentum = session.sql("SELECT ROUND(AVG(MOMENTUM_SCORE), 1) FROM DBT_VR_GOLD.SHOW_MOMENTUM_SCORE").collect()[0][0]
    top_show = session.sql("SELECT SHOW_NAME FROM DBT_VR_GOLD.SHOW_MOMENTUM_SCORE ORDER BY MOMENTUM_RANK LIMIT 1").collect()[0][0]

    col1.metric("Total shows tracked", total_shows)
    col2.metric("Breakout shows", breakout_count)
    col3.metric("Avg momentum", avg_momentum)
    col4.metric("Top show", top_show)

    st.divider()

    # Momentum leaderboard
    st.subheader("Momentum leaderboard")

    limit = st.slider("Number of shows", 10, 50, 20)

    leaderboard = session.sql(f"""
        SELECT
            MOMENTUM_RANK AS "Rank",
            SHOW_NAME AS "Show",
            PRIMARY_PLATFORM AS "Platform",
            ROUND(MOMENTUM_SCORE, 1) AS "Momentum",
            IS_BREAKOUT AS "Breakout",
            ROUND(COALESCE(WIKI_SPIKE_RATIO, 0), 1) AS "Wiki spike",
            COALESCE(TOTAL_TRAILER_VIEWS, 0) AS "YT views",
            COALESCE(REDDIT_COMMENTS_7D, 0) AS "Reddit comments",
            MOMENTUM_REASON AS "Why trending",
            GENRES AS "Genres"
        FROM DBT_VR_GOLD.SHOW_MOMENTUM_SCORE
        ORDER BY MOMENTUM_RANK
        LIMIT {limit}
    """).to_pandas()

    st.dataframe(
        leaderboard,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Momentum": st.column_config.ProgressColumn(
                min_value=0, max_value=100, format="%.1f"
            ),
            "Breakout": st.column_config.CheckboxColumn(),
            "YT views": st.column_config.NumberColumn(format="%d"),
        }
    )

    # Bar chart of top shows
    st.subheader("Momentum score distribution")
    chart_data = session.sql(f"""
        SELECT SHOW_NAME, MOMENTUM_SCORE,
               WIKI_SCORE, REDDIT_SCORE, YOUTUBE_SCORE, TMDB_SCORE
        FROM DBT_VR_GOLD.SHOW_MOMENTUM_SCORE
        ORDER BY MOMENTUM_RANK
        LIMIT 15
    """).to_pandas()

    st.bar_chart(chart_data.set_index("SHOW_NAME")["MOMENTUM_SCORE"])


# ============================================================
# PAGE 2: PLATFORM COMPARISON
# ============================================================
elif page == "📊 Platform Comparison":
    st.header("📊 Platform Comparison")
    st.markdown("Which streaming platform has the strongest content momentum?")

    platform_data = session.sql("""
        SELECT
            PLATFORM AS "Platform",
            TOTAL_SHOWS AS "Shows",
            BREAKOUT_SHOWS AS "Breakouts",
            ROUND(AVG_MOMENTUM_SCORE, 1) AS "Avg momentum",
            ROUND(AVG_RATING, 2) AS "Avg rating",
            ROUND(AVG_POPULARITY, 0) AS "Avg popularity",
            TOP_SHOW AS "Top show",
            ROUND(TOP_SHOW_SCORE, 1) AS "Top score"
        FROM DBT_VR_GOLD.PLATFORM_COMPARISON
        ORDER BY AVG_MOMENTUM_SCORE DESC
    """).to_pandas()

    # Metric cards for top 4 platforms
    if len(platform_data) >= 4:
        cols = st.columns(4)
        for i, col in enumerate(cols):
            if i < len(platform_data):
                row = platform_data.iloc[i]
                col.metric(
                    row["Platform"],
                    f"{row['Avg momentum']} momentum",
                    f"{row['Shows']} shows, {row['Breakouts']} breakouts"
                )

    st.divider()

    # Full comparison table
    st.subheader("Full platform breakdown")
    st.dataframe(
        platform_data,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Avg momentum": st.column_config.ProgressColumn(
                min_value=0, max_value=100, format="%.1f"
            ),
        }
    )

    # Bar chart
    st.subheader("Average momentum by platform")
    st.bar_chart(platform_data.set_index("Platform")["Avg momentum"])


# ============================================================
# PAGE 3: TREND SIGNALS
# ============================================================
elif page == "📈 Trend Signals":
    st.header("📈 Trend Signals")
    st.markdown("Wikipedia pageview trends over time — see how audience interest evolves day by day.")

    # Get available shows
    shows = session.sql("""
        SELECT DISTINCT SHOW_NAME
        FROM DBT_VR_GOLD.WEEKLY_TRENDING_ANALYSIS
        ORDER BY SHOW_NAME
    """).to_pandas()

    if len(shows) > 0:
        selected_shows = st.multiselect(
            "Select shows to compare",
            shows["SHOW_NAME"].tolist(),
            default=shows["SHOW_NAME"].tolist()[:3]
        )

        if selected_shows:
            show_list = "','".join(selected_shows)
            trend_data = session.sql(f"""
                SELECT
                    SHOW_NAME,
                    VIEW_DATE,
                    WIKI_VIEWS,
                    WIKI_AVG_7D,
                    WIKI_SPIKE_RATIO,
                    SPIKE_CATEGORY
                FROM DBT_VR_GOLD.WEEKLY_TRENDING_ANALYSIS
                WHERE SHOW_NAME IN ('{show_list}')
                ORDER BY VIEW_DATE
            """).to_pandas()

            # Line chart of pageviews
            st.subheader("Daily Wikipedia pageviews")
            pivot_data = trend_data.pivot(
                index="VIEW_DATE",
                columns="SHOW_NAME",
                values="WIKI_VIEWS"
            )
            st.line_chart(pivot_data)

            # Spike ratio chart
            st.subheader("Spike ratio (today vs 7-day avg)")
            spike_pivot = trend_data.pivot(
                index="VIEW_DATE",
                columns="SHOW_NAME",
                values="WIKI_SPIKE_RATIO"
            )
            st.line_chart(spike_pivot)

            # Raw data
            with st.expander("View raw data"):
                st.dataframe(trend_data, use_container_width=True, hide_index=True)
    else:
        st.warning("No trend data available yet.")


# ============================================================
# PAGE 4: SPIKE DETECTION
# ============================================================
elif page == "⚡ Spike Detection":
    st.header("⚡ Spike Detection")
    st.markdown("Shows with abnormal Wikipedia pageview spikes — potential breakout signals.")

    spike_filter = st.selectbox(
        "Minimum spike level",
        ["All spikes", "Moderate+ (2x)", "Major only (3x+)"]
    )

    if spike_filter == "Major only (3x+)":
        where = "WHERE SPIKE_CATEGORY = 'major_spike'"
    elif spike_filter == "Moderate+ (2x)":
        where = "WHERE SPIKE_CATEGORY IN ('major_spike', 'moderate_spike')"
    else:
        where = "WHERE SPIKE_CATEGORY != 'normal'"

    spikes = session.sql(f"""
        SELECT
            SHOW_NAME AS "Show",
            PRIMARY_PLATFORM AS "Platform",
            VIEW_DATE AS "Date",
            WIKI_VIEWS AS "Views",
            ROUND(WIKI_AVG_7D, 0) AS "7-day avg",
            ROUND(WIKI_SPIKE_RATIO, 1) AS "Spike ratio",
            SPIKE_CATEGORY AS "Category",
            GENRES AS "Genres"
        FROM DBT_VR_GOLD.WEEKLY_TRENDING_ANALYSIS
        {where}
        ORDER BY WIKI_SPIKE_RATIO DESC
    """).to_pandas()

    if len(spikes) > 0:
        col1, col2, col3 = st.columns(3)
        col1.metric("Total spike events", len(spikes))
        col2.metric("Shows with spikes", spikes["Show"].nunique())
        col3.metric("Highest spike ratio", f"{spikes['Spike ratio'].max()}x")

        st.divider()
        st.dataframe(
            spikes,
            use_container_width=True,
            hide_index=True,
            column_config={
                "Spike ratio": st.column_config.NumberColumn(format="%.1fx"),
                "Views": st.column_config.NumberColumn(format="%d"),
                "7-day avg": st.column_config.NumberColumn(format="%d"),
            }
        )
    else:
        st.info("No spikes detected with the selected filter.")

# ============================================================
# PAGE 5: SENTIMENT ANALYSIS
# ============================================================
elif page == "💬 Sentiment Analysis":
    st.header("💬 Cortex AI Sentiment Analysis")
    st.markdown("Snowflake Cortex SENTIMENT() applied to Reddit comments — real AI inference on live data.")

    st.subheader("Audience mood by platform community")

    sentiment_summary = session.sql("""
        SELECT
            SUBREDDIT AS "Community",
            TOTAL_COMMENTS AS "Comments",
            AVG_SENTIMENT AS "Avg sentiment",
            POSITIVE_PCT AS "Positive %",
            NEGATIVE_PCT AS "Negative %",
            POSITIVE_COUNT AS "Positive",
            NEUTRAL_COUNT AS "Neutral",
            NEGATIVE_COUNT AS "Negative"
        FROM DBT_VR_GOLD.SUBREDDIT_SENTIMENT_SUMMARY
        ORDER BY AVG_SENTIMENT DESC
    """).to_pandas()

    if len(sentiment_summary) > 0:
        col1, col2, col3 = st.columns(3)
        happiest = sentiment_summary.iloc[0]
        angriest = sentiment_summary.iloc[-1]
        total = sentiment_summary["Comments"].sum()

        col1.metric("Total comments analyzed", f"{total:,}")
        col2.metric("Happiest community", f"r/{happiest['Community']}", f"{happiest['Avg sentiment']:.3f}")
        col3.metric("Most critical community", f"r/{angriest['Community']}", f"{angriest['Avg sentiment']:.3f}")

        st.divider()

        st.subheader("Average sentiment by community")
        st.bar_chart(sentiment_summary.set_index("Community")["Avg sentiment"])

        st.subheader("Detailed breakdown")
        st.dataframe(
            sentiment_summary,
            use_container_width=True,
            hide_index=True,
            column_config={
                "Avg sentiment": st.column_config.NumberColumn(format="%.3f"),
                "Positive %": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.1f%%"),
                "Negative %": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.1f%%"),
            }
        )

    st.divider()

    st.subheader("Comment sentiment explorer")

    col1, col2 = st.columns(2)
    with col1:
        filter_type = st.selectbox("Filter by", ["All", "Positive only", "Negative only"])
    with col2:
        subreddit_filter = st.selectbox(
            "Community",
            ["All"] + session.sql("SELECT DISTINCT SUBREDDIT FROM DBT_VR_SILVER.STG_REDDIT_COMMENTS_SENTIMENT ORDER BY SUBREDDIT").to_pandas()["SUBREDDIT"].tolist()
        )

    where_clauses = []
    if filter_type == "Positive only":
        where_clauses.append("SENTIMENT_LABEL = 'positive'")
    elif filter_type == "Negative only":
        where_clauses.append("SENTIMENT_LABEL = 'negative'")
    if subreddit_filter != "All":
        where_clauses.append(f"SUBREDDIT = '{subreddit_filter}'")

    where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

    comments = session.sql(f"""
        SELECT
            SUBREDDIT AS "Community",
            LEFT(BODY, 200) AS "Comment",
            ROUND(SENTIMENT_SCORE, 3) AS "Sentiment",
            SENTIMENT_LABEL AS "Label",
            SCORE AS "Upvotes"
        FROM DBT_VR_SILVER.STG_REDDIT_COMMENTS_SENTIMENT
        {where_sql}
        ORDER BY ABS(SENTIMENT_SCORE) DESC
        LIMIT 50
    """).to_pandas()

    st.dataframe(
        comments,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Sentiment": st.column_config.NumberColumn(format="%.3f"),
        }
    )

    st.divider()
    st.subheader("Cortex AI insight")
    st.info("Sentiment scores are computed in real-time by Snowflake Cortex AI. Each score ranges from -1 (very negative) to +1 (very positive).")

# ============================================================
# FOOTER
# ============================================================
st.sidebar.divider()
st.sidebar.caption("Built by Viveka Radhakrishnan")
st.sidebar.caption("Stack: Fivetran SDK · Snowflake · dbt · Cortex AI · Streamlit")
st.sidebar.caption("[GitHub](https://github.com/vivekaradshan/streaming-breakout-detection)")