
"""Generation des transactions normales et frauduleuses PayTanja."""

import random
import uuid
import math

from datetime import datetime, timezone

from producer.config import (
    NUM_CARDS,
    NUM_MERCHANTS,
    RANDOM_SEED,
    FRAUD_RATE,
    AMOUNT_MULTIPLIER,
    BURST_TRANSACTION_LIMIT,
    IMPOSSIBLE_TRAVEL_DISTANCE_KM,
)


rng = random.Random(RANDOM_SEED)


# ==========================================
# 1. Villes et coordonnees GPS
# ==========================================

CITIES = {
    "Tanger": {"lat": 35.7595, "lon": -5.8340},
    "Casablanca": {"lat": 33.5731, "lon": -7.5898},
    "Rabat": {"lat": 34.0209, "lon": -6.8416},
    "Marrakech": {"lat": 31.6295, "lon": -7.9811},
    "Fes": {"lat": 34.0331, "lon": -5.0003},
    "Agadir": {"lat": 30.4278, "lon": -9.5981},
}


# ==========================================
# 2. Generation des cartes bancaires
# ==========================================

def generate_cards():
    cards = []

    for i in range(1, NUM_CARDS + 1):
        cards.append({
            "carte_id": f"CARD_{i:04d}",
            "ville_habituelle": rng.choice(list(CITIES)),
            "montant_moyen_simule": round(
                rng.uniform(100, 1000), 2
            ),
        })

    return cards


# ==========================================
# 3. Generation des commercants
# ==========================================

def generate_merchants():
    merchants = []

    risk_ids = set(
        rng.sample(range(1, NUM_MERCHANTS + 1), 10)
    )

    for i in range(1, NUM_MERCHANTS + 1):
        city = rng.choice(list(CITIES))

        merchants.append({
            "commercant_id": f"MERCHANT_{i:03d}",
            "ville": city,
            "latitude": CITIES[city]["lat"],
            "longitude": CITIES[city]["lon"],
            "a_risque": i in risk_ids,
        })

    return merchants


CARDS = generate_cards()
MERCHANTS = generate_merchants()

CARD_INDEX = {
    card["carte_id"]: card
    for card in CARDS
}

RISKY_MERCHANTS = [
    merchant for merchant in MERCHANTS
    if merchant["a_risque"]
]

NORMAL_MERCHANTS = [
    merchant for merchant in MERCHANTS
    if not merchant["a_risque"]
]

MERCHANTS_BY_CITY = {
    city: [
        merchant for merchant in NORMAL_MERCHANTS
        if merchant["ville"] == city
    ]
    for city in CITIES
}


# ==========================================
# 4. Fonction commune de creation
# ==========================================

def create_transaction(
    card,
    merchant,
    amount,
    fraud=False,
    fraud_type=None,
):
    return {
        "tx_id": str(uuid.uuid4()),
        "carte_id": card["carte_id"],
        "commercant_id": merchant["commercant_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "montant": round(amount, 2),
        "devise": "MAD",
        "ville": merchant["ville"],
        "latitude": merchant["latitude"],
        "longitude": merchant["longitude"],
        "fraude_injectee": fraud,
        "type_fraude_injectee": fraud_type,
    }


def normal_amount(card):
    return rng.uniform(
        card["montant_moyen_simule"] * 0.5,
        card["montant_moyen_simule"] * 1.5,
    )


# ==========================================
# 5. Transactions normales
# ==========================================

def generate_normal_transaction(card=None):

    if card is None:
        card = rng.choice(CARDS)

    available_merchants = MERCHANTS_BY_CITY[
        card["ville_habituelle"]
    ]

    if not available_merchants:
        available_merchants = NORMAL_MERCHANTS

    merchant = rng.choice(available_merchants)

    return create_transaction(
        card,
        merchant,
        normal_amount(card),
    )


# ==========================================
# 6. Fraude obligatoire : montant anormal
# ==========================================

def generate_amount_fraud():

    transaction = generate_normal_transaction()

    card = CARD_INDEX[transaction["carte_id"]]

    multiplier = rng.uniform(
        AMOUNT_MULTIPLIER + 1,
        AMOUNT_MULTIPLIER * 2,
    )

    transaction["montant"] = round(
        card["montant_moyen_simule"] * multiplier,
        2,
    )

    transaction["fraude_injectee"] = True

    transaction["type_fraude_injectee"] = (
        "montant_anormal"
    )

    return transaction


# ==========================================
# 7. Fraude obligatoire : rafale
# ==========================================

def generate_burst_fraud():

    card = rng.choice(CARDS)

    transactions = []

    count = rng.randint(
        BURST_TRANSACTION_LIMIT + 1,
        BURST_TRANSACTION_LIMIT + 5,
    )

    for _ in range(count):

        transaction = generate_normal_transaction(card)

        transaction["fraude_injectee"] = True

        transaction["type_fraude_injectee"] = "rafale"

        transactions.append(transaction)

    return transactions


# ==========================================
# 8. Calcul de distance : formule Haversine
# ==========================================

def haversine_distance(lat1, lon1, lat2, lon2):

    earth_radius = 6371

    lat1 = math.radians(lat1)
    lon1 = math.radians(lon1)

    lat2 = math.radians(lat2)
    lon2 = math.radians(lon2)

    delta_lat = lat2 - lat1
    delta_lon = lon2 - lon1

    a = (
        math.sin(delta_lat / 2) ** 2
        + math.cos(lat1)
        * math.cos(lat2)
        * math.sin(delta_lon / 2) ** 2
    )

    a = min(1.0, max(0.0, a))

    c = 2 * math.atan2(
        math.sqrt(a),
        math.sqrt(1 - a),
    )

    return earth_radius * c


# ==========================================
# 9. Bonus : voyage impossible
# ==========================================

def generate_impossible_travel_fraud():

    card = rng.choice(CARDS)

    first_transaction = generate_normal_transaction(card)

    distant_merchants = [
        merchant
        for merchant in NORMAL_MERCHANTS
        if haversine_distance(
            first_transaction["latitude"],
            first_transaction["longitude"],
            merchant["latitude"],
            merchant["longitude"],
        ) > IMPOSSIBLE_TRAVEL_DISTANCE_KM
    ]

    if not distant_merchants:
        raise RuntimeError(
            "Aucun commercant suffisamment eloigne."
        )

    second_merchant = rng.choice(distant_merchants)

    second_transaction = create_transaction(
        card=card,
        merchant=second_merchant,
        amount=normal_amount(card),
        fraud=True,
        fraud_type="voyage_impossible",
    )

    return [
        first_transaction,
        second_transaction,
    ]


# ==========================================
# 10. Bonus : commercant a risque
# ==========================================

def generate_risky_merchant_fraud():

    card = rng.choice(CARDS)

    merchant = rng.choice(RISKY_MERCHANTS)

    return create_transaction(
        card=card,
        merchant=merchant,
        amount=normal_amount(card),
        fraud=True,
        fraud_type="commercant_risque",
    )


# ==========================================
# 11. Generation automatique mixte
# ==========================================

def generate_transaction_batch():

    # Transaction normale
    if rng.random() >= FRAUD_RATE:
        return [generate_normal_transaction()]

    # Selection aleatoire du type de fraude
    fraud_type = rng.choice([
        "montant_anormal",
        "rafale",
        "voyage_impossible",
        "commercant_risque",
    ])

    if fraud_type == "montant_anormal":
        return [generate_amount_fraud()]

    if fraud_type == "rafale":
        return generate_burst_fraud()

    if fraud_type == "voyage_impossible":
        return generate_impossible_travel_fraud()

    if fraud_type == "commercant_risque":
        return [generate_risky_merchant_fraud()]

    raise ValueError("Type de fraude inconnu.")
