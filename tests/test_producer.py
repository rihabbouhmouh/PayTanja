
"""Tests unitaires du generateur PayTanja."""

import json

from datetime import datetime

from producer.fraud_generator import (
    CARDS,
    MERCHANTS,
    CITIES,
    CARD_INDEX,
    RISKY_MERCHANTS,
    generate_normal_transaction,
    generate_amount_fraud,
    generate_burst_fraud,
    generate_impossible_travel_fraud,
    generate_risky_merchant_fraud,
    generate_transaction_batch,
    haversine_distance,
)


# ==========================================
# Tests des donnees de reference
# ==========================================

def test_cards_count():
    assert len(CARDS) == 500


def test_merchants_count():
    assert len(MERCHANTS) == 100


def test_cities_count():
    assert len(CITIES) == 6


def test_unique_cards():
    assert len({
        c["carte_id"] for c in CARDS
    }) == 500


def test_unique_merchants():
    assert len({
        m["commercant_id"] for m in MERCHANTS
    }) == 100


def test_risky_merchants():
    assert len(RISKY_MERCHANTS) == 10


# ==========================================
# Tests des transactions normales
# ==========================================

def test_normal_transactions():

    for _ in range(1000):

        tx = generate_normal_transaction()

        assert tx["montant"] > 0
        assert tx["fraude_injectee"] is False
        assert tx["type_fraude_injectee"] is None
        assert tx["devise"] == "MAD"
        assert tx["ville"] in CITIES


def test_unique_transaction_ids():

    transactions = [
        generate_normal_transaction()
        for _ in range(1000)
    ]

    ids = {
        tx["tx_id"]
        for tx in transactions
    }

    assert len(ids) == 1000


def test_timestamp():

    tx = generate_normal_transaction()

    timestamp = datetime.fromisoformat(
        tx["timestamp"]
    )

    assert timestamp.tzinfo is not None


def test_json_serialization():

    tx = generate_normal_transaction()

    encoded = json.dumps(tx)

    decoded = json.loads(encoded)

    assert decoded == tx


# ==========================================
# Test fraude : montant anormal
# ==========================================

def test_amount_fraud():

    for _ in range(100):

        tx = generate_amount_fraud()

        card = CARD_INDEX[tx["carte_id"]]

        mean = card["montant_moyen_simule"]

        assert tx["montant"] > 10 * mean

        assert tx["fraude_injectee"] is True

        assert (
            tx["type_fraude_injectee"]
            == "montant_anormal"
        )


# ==========================================
# Test fraude : rafale
# ==========================================

def test_burst_fraud():

    for _ in range(100):

        transactions = generate_burst_fraud()

        assert len(transactions) > 5

        cards = {
            tx["carte_id"]
            for tx in transactions
        }

        assert len(cards) == 1

        timestamps = [
            datetime.fromisoformat(tx["timestamp"])
            for tx in transactions
        ]

        duration = (
            max(timestamps) - min(timestamps)
        ).total_seconds()

        assert duration <= 60

        assert all(
            tx["fraude_injectee"] is True
            for tx in transactions
        )

        assert all(
            tx["type_fraude_injectee"] == "rafale"
            for tx in transactions
        )


# ==========================================
# Test bonus : voyage impossible
# ==========================================

def test_impossible_travel():

    for _ in range(100):

        first, second = (
            generate_impossible_travel_fraud()
        )

        assert (
            first["carte_id"]
            == second["carte_id"]
        )

        distance = haversine_distance(
            first["latitude"],
            first["longitude"],
            second["latitude"],
            second["longitude"],
        )

        first_time = datetime.fromisoformat(
            first["timestamp"]
        )

        second_time = datetime.fromisoformat(
            second["timestamp"]
        )

        duration = (
            second_time - first_time
        ).total_seconds()

        assert distance > 300

        assert 0 <= duration < 30 * 60

        assert first["fraude_injectee"] is False

        assert second["fraude_injectee"] is True

        assert (
            second["type_fraude_injectee"]
            == "voyage_impossible"
        )


# ==========================================
# Test bonus : commercant a risque
# ==========================================

def test_risky_merchant_fraud():

    risky_ids = {
        merchant["commercant_id"]
        for merchant in RISKY_MERCHANTS
    }

    for _ in range(100):

        tx = generate_risky_merchant_fraud()

        assert tx["commercant_id"] in risky_ids

        assert tx["fraude_injectee"] is True

        assert (
            tx["type_fraude_injectee"]
            == "commercant_risque"
        )


# ==========================================
# Test generation automatique
# ==========================================

def test_mixed_generation():

    transactions = []

    for _ in range(5000):
        transactions.extend(
            generate_transaction_batch()
        )

    normal = [
        tx for tx in transactions
        if not tx["fraude_injectee"]
    ]

    frauds = [
        tx for tx in transactions
        if tx["fraude_injectee"]
    ]

    fraud_types = {
        tx["type_fraude_injectee"]
        for tx in frauds
    }

    assert len(normal) > 0
    assert len(frauds) > 0

    assert fraud_types == {
        "montant_anormal",
        "rafale",
        "voyage_impossible",
        "commercant_risque",
    }

    assert len({
        tx["tx_id"]
        for tx in transactions
    }) == len(transactions)

    json.dumps(transactions)
