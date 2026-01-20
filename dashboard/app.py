import os
import pandas as pd
import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://localhost:8000")

def api_get(path: str, params=None):
    r = requests.get(f"{API_URL}{path}", params=params, timeout=30)
    r.raise_for_status()
    return r.json()

st.set_page_config(page_title="Analytics Dashboard", layout="wide")
st.title("Dashboard Analytics")

@st.cache_data(ttl=30)
def load_kpis():
    return api_get("/kpis")

@st.cache_data(ttl=30)
def load_countries():
    return api_get("/metrics/countries", params={"limit": 20})

kpis = load_kpis()
if not kpis.get("found"):
    st.error("KPIs introuvables. Vérifie l'ingestion Mongo.")
    st.stop()

k = kpis["kpis"]

st.metric("CA total", f"{k.get('ca_total', 0):,.2f} €")
st.metric("Clients", int(k.get("nb_clients_total", 0)))
st.metric("Panier moyen", f"{k.get('panier_moyen_global', 0):,.2f} €")

st.subheader("CA par pays")
c = load_countries()["rows"]
df_c = pd.DataFrame(c)
if not df_c.empty:
    df_c = df_c.sort_values("ca_total", ascending=False)
    st.bar_chart(df_c.set_index("pays")["ca_total"])
else:
    st.info("Aucune donnée country_metrics.")

