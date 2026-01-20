"""
Tests unitarios para el pipeline ETL.
Ejecutar con: pytest tests/ -v
"""

import sys
from pathlib import Path

# Agregar src al path para importar módulos
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline import (
    read_events_jsonl,
    read_transactions_csv,
    read_users_csv,
    aggregate_session_events,
    build_user_session_analysis
)


class TestPipeline:
    """Tests para el pipeline ETL."""
    
    ROOT = Path(__file__).resolve().parents[1]
    DATA_DIR = ROOT / "data"
    
    def test_read_events(self):
        """Test: lectura de eventos JSONL."""
        events = read_events_jsonl(self.DATA_DIR / "sample_events.jsonl")
        
        assert len(events) > 0, "Debe haber eventos"
        assert "event_id" in events.columns
        assert "session_id" in events.columns
        assert events["event_id"].is_unique, "event_id debe ser único"
    
    def test_read_transactions(self):
        """Test: lectura de transacciones CSV."""
        tx = read_transactions_csv(self.DATA_DIR / "sample_transactions.csv")
        
        assert len(tx) > 0, "Debe haber transacciones"
        assert "transaction_id" in tx.columns
        assert tx["amount"].dtype == float, "amount debe ser float"
    
    def test_read_users(self):
        """Test: lectura de usuarios CSV."""
        users = read_users_csv(self.DATA_DIR / "sample_users.csv")
        
        assert len(users) > 0, "Debe haber usuarios"
        assert "user_id" in users.columns
        assert users["user_id"].is_unique, "user_id debe ser único"
    
    def test_aggregate_session_events(self):
        """Test: agregación de eventos por sesión."""
        events = read_events_jsonl(self.DATA_DIR / "sample_events.jsonl")
        agg = aggregate_session_events(events)
        
        assert "session_start" in agg.columns
        assert "session_end" in agg.columns
        assert "event_count" in agg.columns
        assert (agg["event_count"] > 0).all(), "event_count debe ser > 0"
    
    def test_build_user_session_analysis_end_to_end(self):
        """Test: pipeline completo end-to-end."""
        events = read_events_jsonl(self.DATA_DIR / "sample_events.jsonl")
        tx = read_transactions_csv(self.DATA_DIR / "sample_transactions.csv")
        users = read_users_csv(self.DATA_DIR / "sample_users.csv")
        
        result = build_user_session_analysis(events, tx, users)
        
        # Validaciones
        assert len(result) > 0, "Debe haber resultados"
        assert result["transaction_id"].notna().all(), "transaction_id no debe tener nulos"
        assert result["session_id"].notna().all(), "session_id no debe tener nulos"
        assert result["user_id"].notna().all(), "user_id no debe tener nulos"
        
        # Solo sesiones con transacción
        tx_sessions = set(tx["session_id"])
        result_sessions = set(result["session_id"])
        assert result_sessions.issubset(tx_sessions), "Solo deben estar sesiones con transacción"
    
    def test_only_sessions_with_transactions(self):
        """Test: verifica que sesiones sin transacción sean excluidas."""
        events = read_events_jsonl(self.DATA_DIR / "sample_events.jsonl")
        tx = read_transactions_csv(self.DATA_DIR / "sample_transactions.csv")
        users = read_users_csv(self.DATA_DIR / "sample_users.csv")
        
        result = build_user_session_analysis(events, tx, users)
        
        # Sesiones sin transacción (s2, s4) no deben aparecer
        sessions_without_tx = {"s2", "s4"}
        result_sessions = set(result["session_id"])
        
        assert sessions_without_tx.isdisjoint(result_sessions), \
            "Sesiones sin transacción no deben aparecer en el resultado"
