"""
Script para generar datos de ejemplo que simulan las 3 fuentes de datos:
1. Eventos de App (streaming - JSONL)
2. Transacciones de Pagos (batch - CSV)
3. Datos de Usuarios (BD relacional - CSV)
"""

import json
from pathlib import Path
import pandas as pd
from datetime import datetime, timedelta, timezone

# Directorio de datos relativo al script
DATA_DIR = Path(__file__).resolve().parents[1] / "data"


def main():
    """Genera los archivos de datos de ejemplo."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # =========================================================================
    # 1. USUARIOS (simulando tabla PostgreSQL/MySQL)
    # Campos: user_id, signup_date, device_type, country
    # =========================================================================
    users = pd.DataFrame([
        {"user_id": "u1", "signup_date": "2025-01-10", "device_type": "android", "country": "PE"},
        {"user_id": "u2", "signup_date": "2025-02-05", "device_type": "ios", "country": "CO"},
        {"user_id": "u3", "signup_date": "2025-03-12", "device_type": "web", "country": "MX"},
        {"user_id": "u4", "signup_date": "2025-04-20", "device_type": "android", "country": "AR"},
    ])
    users.to_csv(DATA_DIR / "sample_users.csv", index=False)
    print(f"✓ Generado: {DATA_DIR / 'sample_users.csv'} ({len(users)} usuarios)")

    # =========================================================================
    # 2. TRANSACCIONES (batch diario desde GCS/S3)
    # Campos: transaction_id, session_id, user_id, amount, currency, transaction_timestamp
    # =========================================================================
    transactions = pd.DataFrame([
        {"transaction_id": "t1", "session_id": "s1", "user_id": "u1", "amount": 49.90, "currency": "PEN", "transaction_timestamp": "2026-01-18T15:30:00Z"},
        {"transaction_id": "t2", "session_id": "s3", "user_id": "u2", "amount": 10.00, "currency": "USD", "transaction_timestamp": "2026-01-18T19:10:00Z"},
        {"transaction_id": "t3", "session_id": "s5", "user_id": "u4", "amount": 75.50, "currency": "ARS", "transaction_timestamp": "2026-01-18T22:45:00Z"},
    ])
    transactions.to_csv(DATA_DIR / "sample_transactions.csv", index=False)
    print(f"✓ Generado: {DATA_DIR / 'sample_transactions.csv'} ({len(transactions)} transacciones)")

    # =========================================================================
    # 3. EVENTOS DE APP (streaming desde Pub/Sub/Kinesis)
    # Campos: event_id, session_id, user_id, event_type, event_timestamp, event_details
    # =========================================================================
    base = datetime(2026, 1, 18, 15, 0, 0, tzinfo=timezone.utc)
    events = []

    def add_event(event_id, session_id, user_id, event_type, minutes, details):
        """Helper para agregar eventos."""
        events.append({
            "event_id": event_id,
            "session_id": session_id,
            "user_id": user_id,
            "event_type": event_type,
            "event_timestamp": (base + timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z"),
            "event_details": details
        })

    # Sesión s1 (usuario u1) - CON TRANSACCIÓN
    add_event("e1", "s1", "u1", "app_open", 0, {"screen": "home"})
    add_event("e2", "s1", "u1", "view_product", 2, {"product_id": "p100"})
    add_event("e3", "s1", "u1", "add_to_cart", 5, {"product_id": "p100", "quantity": 1})
    add_event("e4", "s1", "u1", "checkout", 20, {"method": "card"})

    # Sesión s2 (usuario u1) - SIN TRANSACCIÓN (abandono)
    add_event("e5", "s2", "u1", "app_open", 60, {"screen": "home"})
    add_event("e6", "s2", "u1", "view_product", 62, {"product_id": "p200"})
    add_event("e7", "s2", "u1", "search", 65, {"query": "zapatos"})

    # Sesión s3 (usuario u2) - CON TRANSACCIÓN + evento late-arriving
    add_event("e8", "s3", "u2", "app_open", 120, {"screen": "home"})
    add_event("e9", "s3", "u2", "checkout", 130, {"method": "wallet"})
    # Late event: llega "después" pero timestamp es anterior (simula retraso de red)
    add_event("e10", "s3", "u2", "view_product", 125, {"product_id": "p300"})

    # Sesión s4 (usuario u3) - SIN TRANSACCIÓN
    add_event("e11", "s4", "u3", "app_open", 200, {"screen": "promotions"})
    add_event("e12", "s4", "u3", "view_product", 205, {"product_id": "p400"})

    # Sesión s5 (usuario u4) - CON TRANSACCIÓN
    add_event("e13", "s5", "u4", "app_open", 300, {"screen": "home"})
    add_event("e14", "s5", "u4", "search", 302, {"query": "electronica"})
    add_event("e15", "s5", "u4", "view_product", 305, {"product_id": "p500"})
    add_event("e16", "s5", "u4", "add_to_cart", 310, {"product_id": "p500", "quantity": 2})
    add_event("e17", "s5", "u4", "checkout", 320, {"method": "card"})

    # Escribir como JSON Lines (formato streaming)
    with open(DATA_DIR / "sample_events.jsonl", "w", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")
    print(f"✓ Generado: {DATA_DIR / 'sample_events.jsonl'} ({len(events)} eventos)")

    print("\n✅ Datos de ejemplo generados exitosamente en ./data/")


if __name__ == "__main__":
    main()
