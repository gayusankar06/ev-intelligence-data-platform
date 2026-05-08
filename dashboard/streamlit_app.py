import streamlit as st
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

import_error = None
try:
    from pyhive import hive
except ModuleNotFoundError as e:
    hive = None
    import_error = e
except Exception as e:
    hive = None
    import_error = e

st.set_page_config(page_title="EV Intelligence Platform", layout="wide", page_icon="⚡")

# Establish Hive Connection
@st.cache_resource
def get_hive_connection():
    try:
        # Connecting to Hive Server running in Docker
        # Try multiple connection methods for robustness
        conn = hive.Connection(host="hive-server", port=10000, username="hive", database="ev_intelligence")
        return conn
    except Exception as e:
        st.error(f"Failed to connect to Hive: {e}")
        st.info("Ensure Hive server is running and accessible at hive-server:10000")
        return None

conn = None
if hive is not None:
    conn = get_hive_connection()

st.title("⚡ Electric Vehicle & Sentiment Intelligence Dashboard")
st.markdown("### Analyzing Public Sentiment and EV Adoption Patterns")

if import_error is not None:
    st.error("Missing Python dependency: pyhive")
    st.markdown(
        "Streamlit cannot connect to Hive because `pyhive` is not installed in this local Python environment. "
        "This is a local environment issue, not a pipeline issue."
    )
    st.info("Recommended: use the Docker Streamlit service at http://localhost:8501 or install pyhive locally.")
    st.code("python -m pip install pyhive[hive]")
    st.code("# On Windows, you may also need Visual C++ Build Tools to install sasl.")
    st.stop()

if conn:
    st.header("Execution & Data Readiness")
    with st.expander("Hive / Airflow Data Status", expanded=True):
        try:
            status_query = "SELECT COUNT(*) FROM fact_ev_adoption"
            fact_rows = pd.read_sql(status_query, conn).iloc[0,0]
            if fact_rows > 0:
                st.success(f"Hive fact table is populated with {fact_rows:,} rows.")
                st.info("Streamlit is showing live Hive data while Airflow continues to run. Refresh to see updated metrics.")
            else:
                st.warning("Hive fact table is currently empty. The Airflow pipeline may still be loading data.")
                st.info("Airflow and Streamlit can run simultaneously. Keep this dashboard open and refresh after tasks complete.")
        except Exception as status_error:
            st.warning("Hive is reachable, but the warehouse tables are not ready yet.")
            st.info("Please confirm the Airflow DAG has created and populated the `fact_ev_adoption` and dimension tables.")
            st.write(status_error)

    # --- Row 1: High Level Metrics ---
    st.header("Executive Summary")
    
    col1, col2, col3 = st.columns(3)
    
    # Due to Hive limitations or speed in local docker, we fetch aggregated data instead of full facts
    try:
        with st.spinner("Loading metrics..."):
            count_query = "SELECT COUNT(*) FROM fact_ev_adoption"
            total_evs = pd.read_sql(count_query, conn).iloc[0,0]
            
            avg_range_query = "SELECT AVG(electric_range) FROM fact_ev_adoption WHERE electric_range > 0"
            avg_range = pd.read_sql(avg_range_query, conn).iloc[0,0]
            
            sentiment_query = "SELECT AVG(sentiment_score) FROM fact_ev_adoption"
            avg_sentiment = pd.read_sql(sentiment_query, conn).iloc[0,0]
            
            col1.metric("Total EV Registrations", f"{total_evs:,.0f}")
            col2.metric("Average Electric Range (mi)", f"{avg_range:.1f}" if avg_range else "N/A")
            col3.metric("Average Sentiment Score", f"{avg_sentiment:.2f}/5.0" if avg_sentiment else "N/A")
            
        # --- Row 2: Visualizations ---
        st.divider()
        st.subheader("Trends & Adoption")
        c1, c2 = st.columns(2)
        
        with c1:
            st.markdown("**Manufacturer Market Share (Top 10)**")
            market_share_query = """
                SELECT m.make, COUNT(f.fact_id) as total
                FROM fact_ev_adoption f
                JOIN dim_ev_model m ON f.model_id = m.model_id
                GROUP BY m.make
                ORDER BY total DESC
                LIMIT 10
            """
            ms_df = pd.read_sql(market_share_query, conn)
            
            if not ms_df.empty:
                fig1, ax1 = plt.subplots()
                sns.barplot(data=ms_df, x='total', y='make', palette='viridis', ax=ax1)
                ax1.set_xlabel("Vehicles Registered")
                ax1.set_ylabel("Manufacturer")
                st.pyplot(fig1)
            else:
                st.info("No manufacturer data available yet. Please ensure pipelines have executed.")
            
        with c2:
            st.markdown("**EV Adoption by Top 10 States**")
            geo_query = """
                SELECT registration_state, COUNT(fact_id) as total
                FROM fact_ev_adoption
                GROUP BY registration_state
                ORDER BY total DESC
                LIMIT 10
            """
            geo_df = pd.read_sql(geo_query, conn)
            
            if not geo_df.empty:
                fig2, ax2 = plt.subplots()
                sns.barplot(data=geo_df, x='registration_state', y='total', palette='magma', ax=ax2)
                ax2.set_xlabel("State")
                ax2.set_ylabel("Vehicles Registered")
                st.pyplot(fig2)
            else:
                st.info("No state adoption data available yet. Please ensure pipelines have executed.")
            
        # --- Row 3: Sentiment Analysis ---
        st.divider()
        st.subheader("Public Sentiment Analysis")
        st.markdown("*Aggregated from YouTube EV Video Comments*")
        
        c3, c4 = st.columns(2)
        
        with c3:
            sentiment_by_make = """
                SELECT m.make, AVG(f.sentiment_score) as avg_sentiment
                FROM fact_ev_adoption f
                JOIN dim_ev_model m ON f.model_id = m.model_id
                GROUP BY m.make
                ORDER BY avg_sentiment DESC
                LIMIT 10
            """
            sent_df = pd.read_sql(sentiment_by_make, conn)
            fig3, ax3 = plt.subplots()
            # Only plot if sentiment data exists
            if not sent_df.empty and not sent_df['avg_sentiment'].isnull().all():
                sns.barplot(data=sent_df, x='avg_sentiment', y='make', palette='coolwarm', ax=ax3)
                ax3.set_xlim(1.0, 5.0)
                ax3.set_xlabel("Average Sentiment (1-5)")
                st.pyplot(fig3)
            else:
                st.info("Insufficient sentiment scoring data available.")
                
    except Exception as e:
        st.error(f"Error executing queries: {e}")
        st.info("Please ensure Hive metastore is initialized and pipelines have executed.")
        
else:
    st.warning("Awaiting Hive Connection... Ensure `docker-compose up` is fully running.")
