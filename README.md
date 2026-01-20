# Reto Técnico: Plataforma de Analítica para Digital Services Inc.

## Introducción

Este repositorio contiene la solución completa al reto técnico de Data Engineer Senior.

**Objetivo**: Diseñar y prototipar un pipeline que unifique 3 fuentes de datos para crear una tabla analítica `user_session_analysis` en BigQuery, conteniendo las sesiones que terminaron en transacción.

---

## Estructura del Proyecto

```
RetoTecnico/
├── README.md                 # Este documento (Parte 1 + Parte 3)
├── requirements.txt          # Dependencias Python
├── .gitignore               # Archivos excluidos de Git
├── src/
│   ├── generate_sample_data.py   # Genera datos de prueba
│   └── pipeline.py               # Pipeline ETL principal (Parte 2)
├── data/
│   ├── sample_events.jsonl       # Eventos simulados (streaming)
│   ├── sample_transactions.csv   # Transacciones simuladas (batch)
│   └── sample_users.csv          # Usuarios simulados (BD)
├── output/
│   ├── user_session_analysis.parquet  # Resultado (BigQuery-ready)
│   └── user_session_analysis.csv      # Resultado (para inspección)
├── docs/
│   └── bq_ddl.sql                # DDL para crear tabla en BigQuery
└── tests/
    └── test_pipeline.py          # Tests unitarios
```

---

## Parte 1: Diseño de la Arquitectura

### 1.1 Diagrama de Arquitectura

Propuesta basada en **Google Cloud Platform (GCP)**:

```mermaid
flowchart LR
    subgraph Fuentes["Fuentes de Datos"]
        A["App Events<br>Pub/Sub JSON"]
        B["Transacciones<br>GCS CSV Diario"]
        C[("Users DB<br>PostgreSQL")]
    end

    subgraph Procesamiento["Capa de Procesamiento"]
        D["Dataflow<br>Streaming ETL"]
        E["Cloud Composer<br>Batch ETL"]
        F["Datastream<br>CDC"]
    end

    subgraph Almacenamiento["Data Warehouse"]
        G[("BigQuery<br>Bronze Events")]
        H[("BigQuery<br>Staging Transactions")]
        I[("BigQuery<br>Staging Users")]
        J["DBT<br>Transformaciones"]
        K[("BigQuery Gold<br>user_session_analysis")]
    end

    A --> D
    B --> E
    C --> F
    D --> G
    E --> H
    F --> I
    G --> J
    H --> J
    I --> J
    J --> K
```

### 1.2 Justificación de Herramientas

| Componente                     | Herramienta              | Justificación                                                                                 |
| ------------------------------ | ------------------------ | ---------------------------------------------------------------------------------------------- |
| **Ingesta Streaming**    | Cloud Pub/Sub            | Serverless, escalamiento automático, integración nativa GCP. Costo por mensaje (económico). |
| **Procesamiento Stream** | Dataflow (Apache Beam)   | Modelo unificado batch/stream, auto-scaling, manejo nativo de watermarks y late data.          |
| **Procesamiento Batch**  | Cloud Composer (Airflow) | Orquestación robusta, DAGs versionados, monitoreo integrado. Estándar de industria.          |
| **CDC**                  | Datastream               | Replicación en tiempo real desde PostgreSQL sin impacto en origen.                            |
| **Data Warehouse**       | BigQuery                 | Serverless, separación storage/compute, SQL estándar, tipos anidados (ARRAY).                |
| **Transformaciones**     | DBT                      | Versionado, testing, documentación automática, modular.                                      |

**¿Por qué Dataflow en lugar de EMR/Spark?**

- Menor carga operacional (no gestionar clusters)
- Mejor para equipos pequeños/startup
- Integración nativa con BigQuery

**¿Por qué Composer en lugar de Step Functions?**

- Mayor flexibilidad para pipelines complejos
- Portabilidad (Airflow es open source)

### 1.3 Modelo de Datos Final

**Tabla**: `user_session_analysis`

| Campo                     | Tipo              | Descripción                       |
| ------------------------- | ----------------- | ---------------------------------- |
| `transaction_id`        | STRING            | ID único de la transacción       |
| `session_id`            | STRING            | ID de la sesión                   |
| `user_id`               | STRING            | ID del usuario                     |
| `amount`                | FLOAT64           | Monto de la transacción           |
| `currency`              | STRING            | Moneda (PEN, USD, etc.)            |
| `transaction_timestamp` | TIMESTAMP         | Momento de la transacción         |
| `session_start`         | TIMESTAMP         | Primer evento de la sesión        |
| `session_end`           | TIMESTAMP         | Último evento de la sesión       |
| `event_count`           | INT64             | Total de eventos en la sesión     |
| `unique_event_types`    | INT64             | Tipos únicos de eventos           |
| `event_types`           | ARRAY`<STRING>` | Lista ordenada de tipos de eventos |
| `signup_date`           | DATE              | Fecha de registro del usuario      |
| `device_type`           | STRING            | Tipo de dispositivo                |
| `country`               | STRING            | País del usuario                  |

**Optimizaciones**:

- **Partición**: `DATE(transaction_timestamp)` - Reduce escaneo para consultas por fecha
- **Clustering**: `user_id, session_id` - Acelera JOINs y filtros frecuentes

**DDL completo**: Ver [`docs/bq_ddl.sql`](docs/bq_ddl.sql)

### 1.4 Manejo de Desafíos

#### Desafío 1: Datos que llegan con retraso (Late-Arriving Data)

**Estrategia**:

1. **Watermarks en Dataflow**: Configurar ventanas de tolerancia (ej. 1 hora) para esperar eventos tardíos
2. **Deduplicación por `event_id`**: Garantiza idempotencia si el mismo evento llega múltiples veces
3. **Tabla de llegadas tardías**: Eventos fuera de watermark van a tabla separada para reprocesamiento
4. **Trigger de actualización**: Jobs batch nocturnos que reconcilian la tabla gold

#### Desafío 2: Control de Calidad de Datos

**Estrategia**:

1. **Validación de esquema**: Rechazar registros que no cumplan tipos esperados
2. **Checks de integridad referencial**: Verificar que `user_id` exista en tabla users
3. **Dead Letter Queue (DLQ)**: Registros inválidos van a bucket/tabla de cuarentena
4. **Monitoreo con alertas**: Great Expectations + Cloud Monitoring para anomalías

---

## Parte 2: Prototipo del Pipeline

### 2.1 Descripción del Pipeline

El script [`src/pipeline.py`](src/pipeline.py) implementa la lógica central del ETL:

**Extracción**:

- `read_events_jsonl()`: Lee eventos desde JSON Lines (simula streaming)
- `read_transactions_csv()`: Lee transacciones CSV (simula batch diario)
- `read_users_csv()`: Lee usuarios CSV (simula extracción de BD)

**Transformación**:

- Normalización de timestamps a UTC
- Limpieza de nulos en campos requeridos
- Deduplicación por IDs únicos (idempotencia)
- Agregación de eventos por `(session_id, user_id)`
- INNER JOIN con transacciones (solo sesiones con compra)
- LEFT JOIN con usuarios (enriquecimiento demográfico)

**Carga**:

- Exporta a Parquet (formato óptimo para BigQuery)
- También genera CSV para inspección manual

### 2.2 Ejecución Local

```bash
# 1. Instalar dependencias
pip install -r requirements.txt

# 2. Generar datos de ejemplo
python src/generate_sample_data.py

# 3. Ejecutar el pipeline
python src/pipeline.py

# 4. Ejecutar tests
python -m pytest tests -v
```

### 2.3 Datos de Ejemplo

Los datos simulan casos reales:

- **Sesión s1**: 4 eventos → transacción exitosa ✓
- **Sesión s2**: 3 eventos → sin transacción (excluida) ✗
- **Sesión s3**: 3 eventos (1 late-arriving) → transacción exitosa ✓
- **Sesión s4**: 2 eventos → sin transacción (excluida) ✗
- **Sesión s5**: 5 eventos → transacción exitosa ✓

**Resultado esperado**: 3 registros en la tabla final (solo s1, s3, s5).

---

## Parte 3: Visión a Futuro (Estrategia)

### 3.1 Evolución para ML: Detección de Fraude en Tiempo Real

**Arquitectura propuesta**:

```mermaid
flowchart LR
    A["Pub/Sub<br>Eventos"] --> B["Dataflow<br>Feature Engineering"]
    B --> C["Feature Store<br>Vertex AI"]
    C --> D["Modelo ML<br>Vertex AI Endpoint"]
    D --> E["Decisión<br>Aprobar/Bloquear"]
    E --> F[("BigQuery<br>Logs de Predicción")]
    F --> G["Reentrenamiento<br>Pipeline MLOps"]
    G --> D
```

**Componentes clave**:

1. **Feature Store (Vertex AI)**: Consistencia de features online/offline
2. **Features en streaming**: Velocidad de transacción, dispositivo nuevo, país inusual
3. **Modelo en endpoint**: Latencia <100ms para scoring en tiempo real
4. **Feedback loop**: Etiquetas de fraude retroalimentan el modelo
5. **MLOps**: Reentrenamiento automático con Vertex Pipelines

### 3.2 Aplicación de GenAI: Data Copilot

**Caso de uso**: Asistente de lenguaje natural para analistas de negocio.

**Implementación**:

- **LangChain + BigQuery SQL Agent**: Traduce preguntas en español a SQL
- **Interfaz**: Slack bot o aplicación web interna

**Ejemplo de interacción**:

```
Analista: "¿Cuál fue el monto total de transacciones de usuarios 
           de Perú en dispositivos Android la semana pasada?"

Data Copilot: Ejecutando query...
            
              Resultado: S/. 15,430.50 en 287 transacciones.
            
              [Ver detalles] [Exportar a Sheet]
```

**Beneficios**:

- Democratiza acceso a datos sin requerir SQL
- Reduce carga del equipo de datos
- Autoservicio con gobernanza (queries auditadas)

---

## Ejecución Completa

```bash
# Clonar repositorio
git clone <repo-url>
cd RetoTecnico

# Crear entorno virtual
python -m venv .venv
# Windows
.venv\Scripts\activate
# Linux/Mac
source .venv/bin/activate

# Instalar dependencias
pip install -r requirements.txt

# Generar datos y ejecutar pipeline
python src/generate_sample_data.py
python src/pipeline.py

# Verificar output
ls output/
# user_session_analysis.parquet
# user_session_analysis.csv

# Ejecutar tests
python -m pytest tests -v
```

---

## Autor

Desarrollado como parte del proceso de selección para Data Engineer Senior.
