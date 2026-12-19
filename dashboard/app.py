"""Streamlit dashboard for PayTanja. Start from the repository root."""
import os

import pandas as pd
import streamlit as st

from dashboard.live import LiveState, RULE_LABELS, filter_rows, poll_alerts, summarize
from producer.config import ALERTS_TOPIC, KAFKA_BOOTSTRAP_SERVERS

st.set_page_config(page_title="PayTanja | Alertes", layout="wide", page_icon=":material/shield:")
st.title("PayTanja — Surveillance des fraudes")
st.caption("Alertes Kafka en direct · Heure UTC")

brokers = KAFKA_BOOTSTRAP_SERVERS
topic = os.getenv("PAYTANJA_DASHBOARD_TOPIC", ALERTS_TOPIC)

with st.sidebar:
    st.header("Flux Kafka")
    st.code(topic, language=None)
    st.caption(brokers)
    refresh = st.toggle("Actualisation automatique (3 s)", value=True)
    if st.button("Réinitialiser la vue"):
        st.session_state.live_state = LiveState()
    st.caption("Au démarrage : 100 derniers offsets par partition, puis suivi des nouveaux messages.")

if "live_state" not in st.session_state:
    st.session_state.live_state = LiveState()


@st.fragment(run_every=3 if refresh else None)
def live_panel():
    state = st.session_state.live_state
    if refresh or st.button("Actualiser maintenant") or state.last_poll is None:
        try:
            poll_alerts(state, brokers, topic)
        except Exception as exc:
            # Display connection failure rather than misrepresent old data as live.
            st.error(f"Lecture Kafka impossible : {exc}")
        else:
            st.success("Kafka accessible · dernière lecture " + state.last_poll.strftime("%H:%M:%S UTC"))
    elif state.last_poll:
        st.info("Actualisation en pause · dernière lecture " + state.last_poll.strftime("%H:%M:%S UTC"))

    if state.discontinuities:
        st.warning("Des offsets ne sont plus accessibles ou ont reculé. Vue indicative ; réinitialiser après recréation du topic.")
    rows = state.rows()
    summary = summarize(rows)
    st.caption(f"Indicateurs sur les {len(rows):,} alertes uniques actuellement en mémoire (max. {state.capacity:,}).")
    c1, c2, c3 = st.columns(3)
    c1.metric("Alertes", summary["alerts"])
    c2.metric("Transactions signalées", summary["transactions"])
    p95 = summary["p95_ms"]
    c3.metric("Latence de détection p95", "N/A" if p95 is None else f"{p95:,.0f} ms",
              help="detected_at − timestamp, hors valeurs négatives ; ce n'est pas la latence de réception Kafka.")
    st.caption(f"Session : {state.duplicates} rejouées · {state.conflicts} conflits · "
               f"{state.invalid} invalides · {state.evicted} évincées. "
               f"Latence : {summary['latency_samples']} observations utilisables.")

    left, right = st.columns(2)
    with left:
        st.subheader("Alertes par règle")
        rules = pd.DataFrame({"Règle": list(RULE_LABELS.values()),
                              "Alertes": [summary["rules"].get(r, 0) for r in RULE_LABELS]})
        st.bar_chart(rules, x="Règle", y="Alertes", horizontal=True, color="#19765a")
    with right:
        st.subheader("Alertes par ville")
        if summary["cities"]:
            cities = pd.DataFrame(sorted(summary["cities"].items()), columns=["Ville", "Alertes"])
            st.bar_chart(cities, x="Ville", y="Alertes", color="#326dac")
        else:
            st.info("En attente d'alertes.")

    st.subheader("Dernières alertes")
    a, b, c = st.columns([2, 2, 1])
    rules = a.multiselect("Règles (vide = toutes)", list(RULE_LABELS),
                          format_func=RULE_LABELS.get, key="rule_filter")
    # Free-text city filter avoids invalidating selections on refresh/eviction.
    city = b.text_input("Ville (vide = toutes)", key="city_filter").strip().casefold()
    score = c.slider("Score minimum", 0.0, 1.0, 0.0, 0.1, key="score_filter")
    selected_cities = {row.ville for row in rows if not city or city in row.ville.casefold()}
    selected = filter_rows(rows, rules or RULE_LABELS, selected_cities, score)
    st.caption(f"{len(selected)} résultat(s) · affichage des 100 plus récentes")
    if selected:
        table = pd.DataFrame([
            {"Détectée à (UTC)": a.detection_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
             "Règle": RULE_LABELS[a.regle], "Ville": a.ville, "Carte": a.carte_id,
             "Montant (MAD)": a.montant, "Score": a.score, "Transaction": a.tx_id}
            for a in selected[:100]
        ])
        st.dataframe(table, hide_index=True,
                     column_config={"Montant (MAD)": st.column_config.NumberColumn(format="%.2f"),
                                    "Score": st.column_config.NumberColumn(format="%.2f")})
    else:
        st.info("Aucune alerte correspondant aux filtres.")

    st.caption("Vue opérationnelle non exhaustive. L'historique de référence reste Iceberg Bronze.")


live_panel()
