"""Export des references initiales de simulation PayTanja."""

import json

from pathlib import Path

from producer.fraud_generator import CARDS, RISKY_MERCHANTS


def main():

    output_dir = Path.home() / "paytanja_data" / "reference"
    output_dir.mkdir(parents=True, exist_ok=True)

    card_means = [
        {
            "carte_id": card["carte_id"],
            "montant_moyen": card["montant_moyen_simule"],
        }
        for card in CARDS
    ]

    risky_merchants = [
        {
            "commercant_id": merchant["commercant_id"]
        }
        for merchant in RISKY_MERCHANTS
    ]

    references = {
        "card_means.json": card_means,
        "risky_merchants.json": risky_merchants,
    }

    for filename, records in references.items():

        path = output_dir / filename

        with path.open("w", encoding="utf-8") as file:

            for record in records:

                file.write(
                    json.dumps(record, ensure_ascii=False)
                    + "\n"
                )

        print(f"{filename} : {len(records)} lignes")

    print(f"Dossier : {output_dir}")
    print("INITIALISATION DES REFERENCES : OK")


if __name__ == "__main__":
    main()