"""Tests unitaires des regles de detection PayTanja."""

import uuid

from datetime import datetime, timezone, timedelta

from streaming.fraud_rules import (
    normalize_score,
    haversine_distance,
    detect_amount_fraud,
    detect_burst_fraud,
    detect_impossible_travel,
    detect_risky_merchant,
    detect_all_frauds,
)


NOW = datetime.now(timezone.utc)


def make_transaction(
    amount=200.0,
    card="CARD_0001",
    merchant="MERCHANT_001",
    city="Tanger",
    latitude=35.7595,
    longitude=-5.8340,
    timestamp=NOW,
):
    return {
        "tx_id": str(uuid.uuid4()),
        "carte_id": card,
        "commercant_id": merchant,
        "timestamp": timestamp.isoformat(),
        "montant": amount,
        "devise": "MAD",
        "ville": city,
        "latitude": latitude,
        "longitude": longitude,
    }


# ==========================================
# 1. Tests montant anormal
# ==========================================

def test_normal_amount():
    tx = make_transaction(amount=200)
    assert detect_amount_fraud(tx, 200) is None


def test_abnormal_amount():
    tx = make_transaction(amount=2500)
    alert = detect_amount_fraud(tx, 200)

    assert alert is not None
    assert alert["regle"] == "montant_anormal"


def test_exact_amount_threshold():
    tx = make_transaction(amount=2000)
    assert detect_amount_fraud(tx, 200) is None


def test_missing_card_mean():
    tx = make_transaction(amount=5000)

    assert detect_amount_fraud(tx, None) is None
    assert detect_amount_fraud(tx, 0) is None


# ==========================================
# 2. Tests rafale
# ==========================================

def test_normal_transaction_frequency():
    current = make_transaction()

    history = [
        make_transaction(
            timestamp=NOW - timedelta(seconds=i)
        )
        for i in range(1, 4)
    ]

    assert detect_burst_fraud(
        current, history
    ) is None


def test_exact_burst_threshold():
    current = make_transaction()

    history = [
        make_transaction(
            timestamp=NOW - timedelta(seconds=i)
        )
        for i in range(1, 5)
    ]

    assert detect_burst_fraud(
        current, history
    ) is None


def test_burst_detected():
    current = make_transaction()

    history = [
        make_transaction(
            timestamp=NOW - timedelta(seconds=i)
        )
        for i in range(1, 6)
    ]

    alert = detect_burst_fraud(current, history)

    assert alert is not None
    assert alert["regle"] == "rafale"
    assert alert["details"]["nombre_transactions"] == 6


def test_burst_outside_window():
    current = make_transaction()

    history = [
        make_transaction(
            timestamp=NOW - timedelta(seconds=61 + i)
        )
        for i in range(10)
    ]

    assert detect_burst_fraud(
        current, history
    ) is None


def test_burst_other_cards():
    current = make_transaction()

    history = [
        make_transaction(card="CARD_0002")
        for _ in range(10)
    ]

    assert detect_burst_fraud(
        current, history
    ) is None


def test_burst_duplicate_ids():
    current = make_transaction()

    previous = make_transaction(
        timestamp=NOW - timedelta(seconds=5)
    )

    history = [previous] * 10

    assert detect_burst_fraud(
        current, history
    ) is None


# ==========================================
# 3. Tests voyage impossible
# ==========================================

def test_haversine_same_city():
    distance = haversine_distance(
        35.7595, -5.8340,
        35.7595, -5.8340,
    )

    assert distance == 0


def test_impossible_travel_detected():
    previous = make_transaction(
        timestamp=NOW - timedelta(minutes=10)
    )

    current = make_transaction(
        city="Agadir",
        latitude=30.4278,
        longitude=-9.5981,
    )

    alert = detect_impossible_travel(
        current, [previous]
    )

    assert alert is not None
    assert alert["regle"] == "voyage_impossible"
    assert alert["details"]["distance_km"] > 300


def test_travel_same_city():
    previous = make_transaction(
        timestamp=NOW - timedelta(minutes=5)
    )

    current = make_transaction()

    assert detect_impossible_travel(
        current, [previous]
    ) is None


def test_travel_outside_window():
    previous = make_transaction(
        timestamp=NOW - timedelta(minutes=30)
    )

    current = make_transaction(
        city="Agadir",
        latitude=30.4278,
        longitude=-9.5981,
    )

    assert detect_impossible_travel(
        current, [previous]
    ) is None


# ==========================================
# 4. Tests commercant a risque
# ==========================================

def test_normal_merchant():
    tx = make_transaction(
        merchant="MERCHANT_001"
    )

    assert detect_risky_merchant(
        tx, {"MERCHANT_010"}
    ) is None


def test_risky_merchant():
    tx = make_transaction(
        merchant="MERCHANT_010"
    )

    alert = detect_risky_merchant(
        tx, {"MERCHANT_010"}
    )

    assert alert is not None
    assert alert["regle"] == "commercant_risque"


# ==========================================
# 5. Tests score et identifiant
# ==========================================

def test_score_bounds():
    assert normalize_score(-1) == 0
    assert normalize_score(2) == 1
    assert normalize_score(0.75) == 0.75


def test_deterministic_alert_id():
    tx = make_transaction(amount=3000)

    first = detect_amount_fraud(tx, 200)
    second = detect_amount_fraud(tx, 200)

    assert first["alert_id"] == second["alert_id"]


# ==========================================
# 6. Tests toutes les regles
# ==========================================

def test_multiple_frauds():
    current = make_transaction(
        amount=5000,
        merchant="MERCHANT_010",
        city="Agadir",
        latitude=30.4278,
        longitude=-9.5981,
    )

    history = [
        make_transaction(
            timestamp=NOW - timedelta(seconds=i)
        )
        for i in range(1, 6)
    ]

    alerts = detect_all_frauds(
        transaction=current,
        history=history,
        card_means={"CARD_0001": 200},
        risky_merchants={"MERCHANT_010"},
    )

    rules = {
        alert["regle"]
        for alert in alerts
    }

    assert rules == {
        "montant_anormal",
        "rafale",
        "voyage_impossible",
        "commercant_risque",
    }

    assert len(alerts) == 4

    assert all(
        0 <= alert["score"] <= 1
        for alert in alerts
    )


def test_no_fraud_labels_required():
    tx = make_transaction(amount=3000)

    assert "fraude_injectee" not in tx

    alerts = detect_all_frauds(
        transaction=tx,
        history=[],
        card_means={"CARD_0001": 200},
        risky_merchants=set(),
    )

    assert len(alerts) == 1
    assert alerts[0]["regle"] == "montant_anormal"


def test_no_alert_for_normal_transaction():
    tx = make_transaction()

    alerts = detect_all_frauds(
        transaction=tx,
        history=[],
        card_means={"CARD_0001": 200},
        risky_merchants=set(),
    )

    assert alerts == []
