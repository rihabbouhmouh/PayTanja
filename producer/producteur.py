
"""Producteur Kafka fiable pour PayTanja."""

import argparse
import json
import time

from collections import Counter

from confluent_kafka import Producer

from producer.config import (
    KAFKA_PRODUCER_CONFIG,
    TRANSACTIONS_TOPIC,
    TRANSACTIONS_PER_SECOND,
)

from producer.fraud_generator import (
    generate_transaction_batch,
)


# ==========================================
# 1. Producteur PayTanja
# ==========================================

class PayTanjaProducer:

    def __init__(self, rate=TRANSACTIONS_PER_SECOND):

        if rate <= 0:
            raise ValueError("Le debit doit etre positif.")

        self.rate = rate

        self.producer = Producer(
            KAFKA_PRODUCER_CONFIG
        )

        self.sent = 0
        self.delivered = 0
        self.failed = 0

        self.fraud_types = Counter()
        self.partitions = Counter()


    # ======================================
    # 2. Confirmation de livraison Kafka
    # ======================================

    def delivery_callback(self, error, message):

        if error is not None:

            self.failed += 1

            print(f"[ERREUR KAFKA] {error}")

            return

        self.delivered += 1

        self.partitions[message.partition()] += 1

        transaction = json.loads(
            message.value().decode("utf-8")
        )

        if transaction["fraude_injectee"]:

            fraud_type = transaction[
                "type_fraude_injectee"
            ]

            self.fraud_types[fraud_type] += 1

        else:
            self.fraud_types["normale"] += 1


    # ======================================
    # 3. Envoi d'une transaction
    # ======================================

    def send_transaction(self, transaction):

        key = transaction["carte_id"]

        value = json.dumps(
            transaction,
            ensure_ascii=False,
        ).encode("utf-8")

        deadline = time.monotonic() + 30

        while True:

            try:

                self.producer.produce(
                    topic=TRANSACTIONS_TOPIC,
                    key=key.encode("utf-8"),
                    value=value,
                    on_delivery=self.delivery_callback,
                )

                self.sent += 1

                break

            except BufferError:

                if time.monotonic() >= deadline:

                    raise RuntimeError(
                        "File Kafka pleine depuis 30 secondes."
                    )

                self.producer.poll(0.5)

        self.producer.poll(0)


    # ======================================
    # 4. Affichage des statistiques
    # ======================================

    def print_progress(self, elapsed):

        rate = self.delivered / max(
            elapsed, 0.001
        )

        print(
            f"[{elapsed:.1f}s] "
            f"Soumises={self.sent} | "
            f"Confirmees={self.delivered} | "
            f"Echecs={self.failed} | "
            f"Debit={rate:.2f} tx/s"
        )


    # ======================================
    # 5. Generation et controle du debit
    # ======================================

    def run(self, duration=0):

        print("=" * 55)
        print("PAYTANJA - PRODUCTEUR KAFKA")
        print("=" * 55)

        print(f"Topic : {TRANSACTIONS_TOPIC}")
        print(f"Debit cible : {self.rate} tx/s")
        print(f"Duree : {duration or 'illimitee'}")
        print("Idempotence : activee")
        print("ACKS : all")
        print("=" * 55)

        start_time = time.monotonic()
        last_report = start_time

        next_send = start_time

        remaining = 0

        try:

            while True:

                elapsed = (
                    time.monotonic() - start_time
                )

                if duration > 0 and elapsed >= duration:
                    break

                if self.failed > 0:
                    break

                batch = generate_transaction_batch()

                for transaction in batch:

                    delay = (
                        next_send - time.monotonic()
                    )

                    if delay > 0:
                        time.sleep(delay)

                    self.send_transaction(transaction)

                    next_send = max(
                        next_send + 1 / self.rate,
                        time.monotonic(),
                    )

                    now = time.monotonic()

                    if now - last_report >= 5:

                        self.print_progress(
                            now - start_time
                        )

                        last_report = now

        except KeyboardInterrupt:

            print("\nArret demande par utilisateur.")

        finally:

            print("\nConfirmation des messages restants...")

            remaining = self.producer.flush(30)

            elapsed = time.monotonic() - start_time

            self.print_summary(
                elapsed,
                remaining,
            )

        return (
            self.failed == 0
            and remaining == 0
            and self.sent == self.delivered
        )


    # ======================================
    # 6. Rapport final
    # ======================================

    def print_summary(self, elapsed, remaining):

        fraud_count = sum(
            count
            for fraud_type, count
            in self.fraud_types.items()
            if fraud_type != "normale"
        )

        real_rate = self.delivered / max(
            elapsed, 0.001
        )

        fraud_percentage = (
            fraud_count / max(self.delivered, 1)
        ) * 100

        print("\n" + "=" * 55)
        print("BILAN FINAL PAYTANJA")
        print("=" * 55)

        print(f"Duree totale : {elapsed:.2f} s")
        print(f"Transactions soumises : {self.sent}")
        print(f"Transactions confirmees : {self.delivered}")
        print(f"Transactions echouees : {self.failed}")
        print(f"Messages en attente : {remaining}")

        print(
            f"Debit reel confirme : {real_rate:.2f} tx/s"
        )

        print(f"Fraudes injectees : {fraud_count}")
        print(f"Taux reel de fraude : {fraud_percentage:.2f}%")

        print("\nRepartition des transactions :")

        for fraud_type, count in sorted(
            self.fraud_types.items()
        ):

            print(f"  {fraud_type}: {count}")

        print("\nRepartition des partitions Kafka :")

        for partition, count in sorted(
            self.partitions.items()
        ):

            print(f"  Partition {partition}: {count}")

        print("\nVerification de livraison :")

        if (
            self.sent == self.delivered
            and self.failed == 0
            and remaining == 0
        ):

            print("LIVRAISON KAFKA : OK")

        else:

            print("LIVRAISON KAFKA : ECHEC OU INCOMPLETE")

        if real_rate >= TRANSACTIONS_PER_SECOND:

            print("OBJECTIF DEBIT >= 20 tx/s : OK")

        else:

            print("OBJECTIF DEBIT >= 20 tx/s : NON ATTEINT")

        print("=" * 55)


# ==========================================
# 7. Point d'entree
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="Producteur Kafka PayTanja"
    )

    parser.add_argument(
        "--rate",
        type=int,
        default=TRANSACTIONS_PER_SECOND,
        help="Nombre cible de transactions par seconde",
    )

    parser.add_argument(
        "--duration",
        type=int,
        default=0,
        help="Duree en secondes, 0 = illimitee",
    )

    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate doit etre positif")

    if args.duration < 0:
        parser.error("--duration doit etre positive ou nulle")

    producer = PayTanjaProducer(
        rate=args.rate
    )

    success = producer.run(
        duration=args.duration
    )

    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
