import json
import time
import pandas as pd
import plotly.express as px
import streamlit as st
from kafka import KafkaConsumer
from pattern_engine import discover_patterns
from producer import generate_event

st.set_page_config(
    page_title="Supply Chain Kafka Pattern Discovery",
    page_icon="📦",
    layout="wide",
)

st.title("📦 Supply Chain Data Analytics: Apache Kafka Pattern Discovery")
st.caption("Real-Time Kafka Stream Ingestion • Sliding-Window Aggregation • Isolation Forest Pattern Mining")

# --- Sidebar Controls ---
with st.sidebar:
    st.header("⚙️ Kafka Stream Settings")
    mode = st.radio(
        "Data Source",
        ["Apache Kafka Broker (localhost:9092)", "Built-in Simulator (Offline Fallback)"],
    )
    broker_url = st.text_input("Bootstrap Server", value="localhost:9092")
    topic_name = st.text_input("Kafka Topic", value="supply_chain_events")
    window_size = st.slider("Sliding Window (Events)", min_value=20, max_value=300, value=100, step=10)
    refresh_sec = st.slider("Poll Interval (Seconds)", min_value=0.5, max_value=5.0, value=1.5, step=0.5)

    c1, c2 = st.columns(2)
    if c1.button("▶ Start Stream", use_container_width=True):
        st.session_state.streaming = True
    if c2.button("⏹ Pause", use_container_width=True):
        st.session_state.streaming = False

    if st.button("🗑 Reset Window", use_container_width=True):
        st.session_state.events = []
        st.session_state.kafka_meta = {"partition": "-", "latest_offset": 0, "total_consumed": 0}

# --- Session State ---
if "events" not in st.session_state:
    st.session_state.events = [generate_event(i) for i in range(1, 21)]
if "streaming" not in st.session_state:
    st.session_state.streaming = False
if "sim_counter" not in st.session_state:
    st.session_state.sim_counter = 21
if "kafka_meta" not in st.session_state:
    st.session_state.kafka_meta = {"partition": 0, "latest_offset": 0, "total_consumed": 0}


# --- Poll Kafka or Simulator ---
def poll_stream():
    if mode == "Built-in Simulator (Offline Fallback)":
        for _ in range(3):
            ev = generate_event(st.session_state.sim_counter)
            st.session_state.events.append(ev)
            st.session_state.sim_counter += 1
            st.session_state.kafka_meta["total_consumed"] += 1
    else:
        try:
            consumer = KafkaConsumer(
                topic_name,
                bootstrap_servers=[broker_url],
                auto_offset_reset="latest",
                enable_auto_commit=True,
                consumer_timeout_ms=900,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            for msg in consumer:
                st.session_state.events.append(msg.value)
                st.session_state.kafka_meta["partition"] = msg.partition
                st.session_state.kafka_meta["latest_offset"] = msg.offset
                st.session_state.kafka_meta["total_consumed"] += 1
            consumer.close()
        except Exception as err:
            st.error(
                f"Cannot connect to Kafka at `{broker_url}`: {err}\n\n"
                "Make sure Kafka Server and `producer.py` are running, or switch to Built-in Simulator."
            )
            st.session_state.streaming = False


if st.session_state.streaming:
    poll_stream()

# Keep sliding window bounded
st.session_state.events = st.session_state.events[-window_size:]
raw_df = pd.DataFrame(st.session_state.events)
results = discover_patterns(raw_df)
df = results["annotated_df"]
insights = results["insights"]
hub_summary = results["hub_summary"]

# --- KPI Row ---
k1, k2, k3, k4, k5 = st.columns(5)
avg_delay = df["delay_hours"].mean() if not df.empty else 0.0
anomaly_cnt = int(df["is_anomaly"].sum()) if "is_anomaly" in df else 0
total_units = int(df["order_qty"].sum()) if not df.empty else 0

k1.metric("Window Events", len(df), "LIVE" if st.session_state.streaming else "PAUSED")
k2.metric("Mean Transit Delay", f"{avg_delay:.1f} hrs", f"{avg_delay - 4.0:+.1f}h vs SLA", delta_color="inverse")
k3.metric("Discovered Anomalies", anomaly_cnt, f"{(anomaly_cnt / max(1, len(df))) * 100:.1f}% rate", delta_color="inverse")
k4.metric("Order Volume", f"{total_units:,} units")
k5.metric("Kafka Latest Offset", st.session_state.kafka_meta["latest_offset"], f"Part: {st.session_state.kafka_meta['partition']}")

# --- Pattern Discovery Insights ---
st.subheader("🔍 Discovered Supply Chain Patterns")
if insights:
    cols = st.columns(len(insights))
    for i, insight in enumerate(insights):
        cols[i].info(insight)
else:
    st.info("Awaiting more streaming events to discover patterns...")

# --- Tabs for Analytics & Kafka Telemetry ---
tab1, tab2, tab3 = st.tabs(["📊 Pattern Visualizations", "🏭 Hub Aggregation Table", "📡 Live Kafka Event Log"])

with tab1:
    col_left, col_right = st.columns(2)
    with col_left:
        st.markdown("**Hub Transit Delay Distribution (Bottleneck Detection)**")
        if not df.empty:
            fig_box = px.box(
                df,
                x="hub",
                y="delay_hours",
                color="hub",
                points="all",
                template="plotly_dark",
                labels={"delay_hours": "Delay (Hours)", "hub": "Hub"},
            )
            fig_box.update_layout(showlegend=False, height=370)
            st.plotly_chart(fig_box, use_container_width=True)

    with col_right:
        st.markdown("**Isolation Forest Pattern Clusters (Order Qty vs. Delay)**")
        if not df.empty and "discovered_pattern" in df:
            fig_scatter = px.scatter(
                df,
                x="order_qty",
                y="delay_hours",
                color="discovered_pattern",
                size="shipping_cost",
                hover_data=["event_id", "hub", "category", "stock_level"],
                template="plotly_dark",
                color_discrete_map={
                    "Normal Flow": "#2ecc71",
                    "Route Bottleneck": "#e74c3c",
                    "Stockout / Demand Spike": "#f39c12",
                    "Cost / Volume Outlier": "#9b59b6",
                },
            )
            fig_scatter.update_layout(height=370)
            st.plotly_chart(fig_scatter, use_container_width=True)

with tab2:
    st.markdown("**Sliding-Window Hub Performance Summary**")
    if not hub_summary.empty:
        st.dataframe(hub_summary, use_container_width=True, hide_index=True)

with tab3:
    st.markdown("**Real-Time Consumed Kafka Messages (Newest First)**")
    if not df.empty:
        cols_to_show = [
            "timestamp", "event_id", "hub", "category", "carrier",
            "order_qty", "stock_level", "delay_hours", "discovered_pattern",
        ]
        st.dataframe(df[cols_to_show].iloc[::-1].head(20), use_container_width=True, hide_index=True)

if st.session_state.streaming:
    time.sleep(refresh_sec)
    st.rerun()