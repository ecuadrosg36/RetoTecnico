"""
Pipeline ETL para Digital Services Inc.

Este script simula la lógica de transformación principal del pipeline de datos.
Lee datos de ejemplo de 3 fuentes, realiza transformaciones y genera el resultado
listo para cargar en BigQuery (tabla user_session_analysis).

Tecnología: Pandas (para simplicidad del prototipo)
"""

import json
from pathlib import Path
import pandas as pd

# Rutas relativas al script
ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "output"


# =============================================================================
# FUNCIONES DE EXTRACCIÓN (Ingesta de las 3 fuentes)
# =============================================================================

def read_events_jsonl(path: Path) -> pd.DataFrame:
    """
    Lee eventos de app desde archivo JSON Lines (simula streaming Pub/Sub).
    
    Incluye:
    - Normalización de timestamps a UTC
    - Eliminación de registros con campos nulos
    - Deduplicación por event_id (idempotencia)
    """
    rows = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():  # Ignorar líneas vacías
                rows.append(json.loads(line))
    
    df = pd.DataFrame(rows)
    
    # Normalización de timestamp
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], utc=True, errors="coerce")
    
    # Limpieza: eliminar registros con campos requeridos nulos
    required_fields = ["event_id", "session_id", "user_id", "event_type", "event_timestamp"]
    df = df.dropna(subset=required_fields)
    
    # Deduplicación: mantener solo primera ocurrencia de cada event_id
    df = df.drop_duplicates(subset=["event_id"], keep="first")
    
    print(f"  → Eventos cargados: {len(df)}")
    return df


def read_transactions_csv(path: Path) -> pd.DataFrame:
    """
    Lee transacciones de pagos desde CSV (simula batch diario GCS/S3).
    
    Incluye:
    - Normalización de timestamps
    - Validación de campos requeridos
    - Deduplicación por transaction_id
    """
    df = pd.read_csv(path)
    
    # Normalización de timestamp
    df["transaction_timestamp"] = pd.to_datetime(df["transaction_timestamp"], utc=True, errors="coerce")
    
    # Limpieza
    required_fields = ["transaction_id", "session_id", "user_id", "amount", "currency", "transaction_timestamp"]
    df = df.dropna(subset=required_fields)
    
    # Deduplicación
    df = df.drop_duplicates(subset=["transaction_id"], keep="first")
    
    print(f"  → Transacciones cargadas: {len(df)}")
    return df


def read_users_csv(path: Path) -> pd.DataFrame:
    """
    Lee datos de usuarios desde CSV (simula extracción de PostgreSQL/MySQL).
    
    Incluye:
    - Conversión de fecha de registro
    - Validación de campos requeridos
    - Deduplicación por user_id
    """
    df = pd.read_csv(path)
    
    # Conversión de fecha
    df["signup_date"] = pd.to_datetime(df["signup_date"], errors="coerce").dt.date
    
    # Limpieza
    df = df.dropna(subset=["user_id"])
    
    # Deduplicación
    df = df.drop_duplicates(subset=["user_id"], keep="first")
    
    print(f"  → Usuarios cargados: {len(df)}")
    return df


# =============================================================================
# FUNCIONES DE TRANSFORMACIÓN
# =============================================================================

def aggregate_session_events(events: pd.DataFrame) -> pd.DataFrame:
    """
    Agrega eventos por sesión para crear métricas de sesión.
    
    Maneja late-arriving data ordenando por timestamp real del evento
    (no por orden de llegada).
    
    Métricas calculadas:
    - session_start: primer evento de la sesión
    - session_end: último evento de la sesión
    - event_count: total de eventos
    - unique_event_types: cantidad de tipos únicos
    - event_types: lista ordenada de tipos de eventos
    """
    # Ordenar por timestamp real (maneja datos que llegan tarde)
    events = events.sort_values(["session_id", "event_timestamp"])
    
    # Agregación por sesión
    agg = events.groupby(["session_id", "user_id"]).agg(
        session_start=("event_timestamp", "min"),
        session_end=("event_timestamp", "max"),
        event_count=("event_id", "count"),
        unique_event_types=("event_type", lambda s: int(s.nunique())),
        event_types=("event_type", lambda s: list(s)),
    ).reset_index()
    
    return agg


def build_user_session_analysis(events_df: pd.DataFrame, 
                                 tx_df: pd.DataFrame, 
                                 users_df: pd.DataFrame) -> pd.DataFrame:
    """
    Construye la tabla gold user_session_analysis.
    
    Requisito del reto: 
    "por cada sesión que resultó en una transacción, la información consolidada 
    del usuario, los eventos de la sesión y los detalles de la transacción"
    
    Esto implica:
    - INNER JOIN entre sesiones y transacciones (solo sesiones con compra)
    - LEFT JOIN con usuarios (enriquecimiento demográfico)
    """
    print("\n[Transformación]")
    
    # Paso 1: Agregar eventos por sesión
    session_agg = aggregate_session_events(events_df)
    print(f"  → Sesiones agregadas: {len(session_agg)}")
    
    # Paso 2: INNER JOIN con transacciones
    # Solo mantenemos sesiones que terminaron en transacción
    merged = session_agg.merge(
        tx_df,
        on=["session_id", "user_id"],
        how="inner"
    )
    print(f"  → Sesiones con transacción: {len(merged)}")
    
    # Paso 3: LEFT JOIN con usuarios
    # Enriquecemos con datos demográficos
    merged = merged.merge(
        users_df,
        on="user_id",
        how="left"
    )
    
    # Paso 4: Construir esquema final (alineado con DDL de BigQuery)
    out = pd.DataFrame({
        "transaction_id": merged["transaction_id"],
        "session_id": merged["session_id"],
        "user_id": merged["user_id"],
        "amount": merged["amount"].astype(float),
        "currency": merged["currency"],
        "transaction_timestamp": merged["transaction_timestamp"],
        "session_start": merged["session_start"],
        "session_end": merged["session_end"],
        "event_count": merged["event_count"].astype(int),
        "unique_event_types": merged["unique_event_types"].astype(int),
        "event_types": merged["event_types"],
        "signup_date": merged["signup_date"],
        "device_type": merged["device_type"],
        "country": merged["country"],
    })
    
    # Validaciones de calidad
    assert out["transaction_id"].notna().all(), "transaction_id tiene nulos"
    assert out["session_id"].notna().all(), "session_id tiene nulos"
    assert out["user_id"].notna().all(), "user_id tiene nulos"
    
    return out


# =============================================================================
# FUNCIÓN PRINCIPAL
# =============================================================================

def main():
    """Ejecuta el pipeline ETL completo."""
    print("=" * 60)
    print("Pipeline ETL - Digital Services Inc.")
    print("=" * 60)
    
    # Crear directorio de salida
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    
    # EXTRACCIÓN
    print("\n[Extracción]")
    events = read_events_jsonl(DATA_DIR / "sample_events.jsonl")
    transactions = read_transactions_csv(DATA_DIR / "sample_transactions.csv")
    users = read_users_csv(DATA_DIR / "sample_users.csv")
    
    # TRANSFORMACIÓN + CARGA
    result = build_user_session_analysis(events, transactions, users)
    
    # CARGA (Guardar resultado)
    print("\n[Carga]")
    
    # Formato Parquet (óptimo para BigQuery)
    parquet_path = OUT_DIR / "user_session_analysis.parquet"
    result.to_parquet(parquet_path, index=False)
    print(f"  → Parquet: {parquet_path}")
    
    # También CSV para fácil inspección
    csv_path = OUT_DIR / "user_session_analysis.csv"
    result.to_csv(csv_path, index=False)
    print(f"  → CSV: {csv_path}")
    
    # Mostrar resultado
    print("\n" + "=" * 60)
    print("RESULTADO: user_session_analysis")
    print("=" * 60)
    print(result.to_string(index=False))
    
    print(f"\n✅ Pipeline completado. {len(result)} registros generados.")


if __name__ == "__main__":
    main()
