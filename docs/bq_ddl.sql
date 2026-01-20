-- =============================================================================
-- DDL para BigQuery: Tabla user_session_analysis
-- =============================================================================
-- Esta tabla contiene, por cada sesión que resultó en transacción,
-- la información consolidada del usuario, eventos de la sesión y transacción.
-- =============================================================================

-- Crear dataset si no existe
-- CREATE SCHEMA IF NOT EXISTS `YOUR_PROJECT.analytics`;

-- Crear tabla optimizada
CREATE OR REPLACE TABLE `YOUR_PROJECT.analytics.user_session_analysis`
(
    -- Identificadores
    transaction_id STRING NOT NULL,
    session_id STRING NOT NULL,
    user_id STRING NOT NULL,
    
    -- Datos de transacción
    amount FLOAT64,
    currency STRING,
    transaction_timestamp TIMESTAMP,
    
    -- Datos de sesión (agregados de eventos)
    session_start TIMESTAMP,
    session_end TIMESTAMP,
    event_count INT64,
    unique_event_types INT64,
    event_types ARRAY<STRING>,
    
    -- Datos de usuario
    signup_date DATE,
    device_type STRING,
    country STRING
)
-- Partición por fecha de transacción (reduce costos de escaneo)
PARTITION BY DATE(transaction_timestamp)
-- Clustering para optimizar filtros frecuentes
CLUSTER BY user_id, session_id
OPTIONS(
    description="Tabla gold: sesiones que terminaron en transacción con datos consolidados"
);

-- =============================================================================
-- Ejemplo de query analítica
-- =============================================================================
/*
SELECT 
    country,
    COUNT(*) as total_transactions,
    SUM(amount) as total_revenue,
    AVG(event_count) as avg_events_per_session
FROM `YOUR_PROJECT.analytics.user_session_analysis`
WHERE DATE(transaction_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY country
ORDER BY total_revenue DESC;
*/
