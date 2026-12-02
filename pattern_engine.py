import pandas as pd
from sklearn.ensemble import IsolationForest


def discover_patterns(df: pd.DataFrame) -> dict:
    """
    Discovers actionable patterns from a sliding window of Kafka supply chain events:
    1. Route Bottleneck Patterns (Hub delay clustering)
    2. Bullwhip / Stockout Patterns (Order-to-Inventory ratio spikes)
    3. Multi-dimensional Outliers via Isolation Forest
    """
    if df.empty or len(df) < 5:
        return {"annotated_df": df, "insights": [], "hub_summary": pd.DataFrame()}

    data = df.copy()
    data["stock_ratio"] = (data["order_qty"] / (data["stock_level"] + 1)).round(2)

    # Unsupervised Anomaly & Pattern Detection
    features = data[["delay_hours", "order_qty", "stock_level", "shipping_cost"]]
    model = IsolationForest(contamination=0.14, random_state=42)
    data["anomaly_flag"] = model.fit_predict(features)
    data["is_anomaly"] = data["anomaly_flag"] == -1

    def classify_pattern(row):
        if row["delay_hours"] >= 15:
            return "Route Bottleneck"
        if row["stock_ratio"] >= 1.5:
            return "Stockout / Demand Spike"
        if row["is_anomaly"]:
            return "Cost / Volume Outlier"
        return "Normal Flow"

    data["discovered_pattern"] = data.apply(classify_pattern, axis=1)

    # Generate automated insights
    insights = []

    hub_delays = data.groupby("hub")["delay_hours"].mean()
    worst_hub = hub_delays.idxmax()
    if hub_delays[worst_hub] >= 5.0:
        insights.append(
            f"**Hub Bottleneck Pattern:** `{worst_hub}` exhibits the highest mean transit delay at **{hub_delays[worst_hub]:.1f} hrs**."
        )

    stock_alerts = data[data["discovered_pattern"] == "Stockout / Demand Spike"]
    if not stock_alerts.empty:
        top_cat = stock_alerts["category"].mode()[0]
        insights.append(
            f"**Bullwhip Demand Pattern:** `{top_cat}` triggered **{len(stock_alerts)}** stockout-risk surges (Order/Stock ratio ≥ 1.5)."
        )

    carrier_delays = data.groupby("carrier")["delay_hours"].mean()
    best_carrier = carrier_delays.idxmin()
    insights.append(
        f"**Optimal Carrier Pattern:** `{best_carrier}` maintains the lowest average delay (**{carrier_delays[best_carrier]:.1f} hrs**)."
    )

    hub_summary = (
        data.groupby("hub")
        .agg(
            shipments=("event_id", "count"),
            avg_delay_hrs=("delay_hours", "mean"),
            total_units=("order_qty", "sum"),
            anomalies=("is_anomaly", "sum"),
        )
        .reset_index()
        .round(2)
    )

    return {
        "annotated_df": data,
        "insights": insights,
        "hub_summary": hub_summary,
    }