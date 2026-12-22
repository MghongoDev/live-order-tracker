"""Show running totals from Postgres in a Streamlit app."""

import pandas as pd
import psycopg
import streamlit as st

from consumer import DEFAULT_DSN

TOTALS_SQL = """
SELECT town, product, count(*) AS orders, sum(qty * unit_price) AS revenue
FROM orders GROUP BY town, product ORDER BY revenue DESC
"""


@st.cache_data(ttl=2)
def load_totals():
    with psycopg.connect(DEFAULT_DSN, autocommit=True) as db:
        rows = db.execute(TOTALS_SQL).fetchall()
    return pd.DataFrame(rows, columns=["town", "product", "orders", "revenue"])


st.set_page_config(page_title="Live order totals", layout="wide")
st.title("Live order totals")

if st.button("Refresh"):
    st.cache_data.clear()

df = load_totals()
st.caption(f"{len(df)} town/product rows")
st.dataframe(df)

by_town = df.groupby("town", as_index=False)["revenue"].sum()
st.subheader("Revenue by town")
st.bar_chart(by_town.set_index("town")["revenue"])