"""Regles de detection de fraude PayTanja."""

import math
import hashlib

from datetime import datetime, timezone

from producer.config import (
    AMOUNT_MULTIPLIER,
    BURST_TRANSACTION_LIMIT,
    BURST_WINDOW_SECONDS,
    IMPOSSIBLE_TRAVEL_DISTANCE_KM,
    IMPOSSIBLE_TRAVEL_WINDOW_MINUTES,
)


# ==========================================
# 1. Fonctions utilitaires
# ==========================================

def parse_timestamp(value):
    if isinstance(value, datetime):
        timestamp = value
    else:
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc)


def normalize_score(score):
    return round(max(0.0, min(1.0, float(score))), 4)


def haversine_distance(lat1, lon1, lat2, lon2):
    radius = 6371.0

    lat1, lon1, lat2, lon2 = map(
        math.radians,
        [lat1, lon1, lat2, lon2],
    )

    delta_lat = lat2 - lat1
    delta_lon = lon2 - lon1

    a = (
        math.sin(delta_lat / 2) ** 2
        + math.cos(lat1)
        * math.cos(lat2)
        * math.sin(delta_lon / 2) ** 2
    )

    a = max(0.0, min(1.0, a))

    return radius * 2 * math.atan2(
        math.sqrt(a),
        math.sqrt(1 - a),
    )


# ==========================================
# 2. Creation d'une alerte
# ==========================================

def create_alert(transaction, rule, score, details):
    alert_key = f"{transaction['tx_id']}:{rule}"

    alert_id = hashlib.sha256(
        alert_key.encode("utf-8")
    ).hexdigest()

    return {
        "alert_id": alert_id,
        "tx_id": transaction["tx_id"],
        "carte_id": transaction["carte_id"],
        "commercant_id": transaction["commercant_id"],
        "timestamp": parse_timestamp(
            transaction["timestamp"]
        ).isoformat(),
        "detected_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "ville": transaction["ville"],
        "montant": float(transaction["montant"]),
        "regle": rule,
        "score": normalize_score(score),
        "details": details,
    }


# ==========================================
# 3. Regle obligatoire : montant anormal
# ==========================================

def detect_amount_fraud(transaction, card_mean):
    if card_mean is None or card_mean <= 0:
        return None

    amount = float(transaction["montant"])
    threshold = card_mean * AMOUNT_MULTIPLIER

    if amount <= threshold:
        return None

    ratio = amount / card_mean

    score = min(
        1.0,
        ratio / (AMOUNT_MULTIPLIER * 2),
    )

    return create_alert(
        transaction=transaction,
        rule="montant_anormal",
        score=score,
        details={
            "montant_moyen": round(card_mean, 2),
            "seuil": round(threshold, 2),
            "ratio": round(ratio, 2),
        },
    )


# ==========================================
# 4. Regle obligatoire : rafale
# ==========================================

def detect_burst_fraud(transaction, history):
    current_time = parse_timestamp(
        transaction["timestamp"]
    )

    recent_ids = {transaction["tx_id"]}

    for previous in history:
        if previous["carte_id"] != transaction["carte_id"]:
            continue

        previous_time = parse_timestamp(
            previous["timestamp"]
        )

        elapsed = (
            current_time - previous_time
        ).total_seconds()

        if 0 <= elapsed <= BURST_WINDOW_SECONDS:
            recent_ids.add(previous["tx_id"])

    count = len(recent_ids)

    if count <= BURST_TRANSACTION_LIMIT:
        return None

    score = min(
        1.0,
        count / (BURST_TRANSACTION_LIMIT * 2),
    )

    return create_alert(
        transaction=transaction,
        rule="rafale",
        score=score,
        details={
            "nombre_transactions": count,
            "fenetre_secondes": BURST_WINDOW_SECONDS,
        },
    )


# ==========================================
# 5. Bonus : voyage impossible
# ==========================================

def detect_impossible_travel(transaction, history):
    current_time = parse_timestamp(
        transaction["timestamp"]
    )

    max_seconds = IMPOSSIBLE_TRAVEL_WINDOW_MINUTES * 60
    candidates = []

    for previous in history:
        if previous["carte_id"] != transaction["carte_id"]:
            continue

        if previous["tx_id"] == transaction["tx_id"]:
            continue

        previous_time = parse_timestamp(
            previous["timestamp"]
        )

        elapsed = (
            current_time - previous_time
        ).total_seconds()

        if not 0 <= elapsed < max_seconds:
            continue

        distance = haversine_distance(
            previous["latitude"],
            previous["longitude"],
            transaction["latitude"],
            transaction["longitude"],
        )

        if distance > IMPOSSIBLE_TRAVEL_DISTANCE_KM:
            candidates.append(
                (previous, distance, elapsed)
            )

    if not candidates:
        return None

    previous, distance, elapsed = max(
        candidates,
        key=lambda item: item[1],
    )

    score = min(
        1.0,
        distance / (IMPOSSIBLE_TRAVEL_DISTANCE_KM * 2),
    )

    return create_alert(
        transaction=transaction,
        rule="voyage_impossible",
        score=score,
        details={
            "ville_precedente": previous["ville"],
            "ville_actuelle": transaction["ville"],
            "tx_id_precedent": previous["tx_id"],
            "distance_km": round(distance, 2),
            "duree_secondes": round(elapsed, 3),
        },
    )


# ==========================================
# 6. Bonus : commercant a risque
# ==========================================

def detect_risky_merchant(transaction, risky_merchants):
    if transaction["commercant_id"] not in risky_merchants:
        return None

    return create_alert(
        transaction=transaction,
        rule="commercant_risque",
        score=0.8,
        details={
            "commercant_id": transaction["commercant_id"],
            "liste_surveillance": True,
        },
    )


# ==========================================
# 7. Application des quatre regles
# ==========================================

def detect_all_frauds(
    transaction,
    history,
    card_means,
    risky_merchants,
):
    card_mean = card_means.get(transaction["carte_id"])
    history = list(history)

    results = [
        detect_amount_fraud(
            transaction,
            card_mean,
        ),
        detect_burst_fraud(
            transaction,
            history,
        ),
        detect_impossible_travel(
            transaction,
            history,
        ),
        detect_risky_merchant(
            transaction,
            risky_merchants,
        ),
    ]

    return [
        alert
        for alert in results
        if alert is not None
    ]
