# RetailFlow — Documento de Arquitectura de Software

**Proyecto:** RetailFlow  
**Versión:** 0.5  
**Estado:** Borrador para revisión  
**Tipo:** Arquitectura de Plataforma de Ingeniería de Datos

---

## 1. Introducción

### 1.1 Propósito

Este documento describe la arquitectura técnica propuesta para RetailFlow, incluyendo sus componentes, responsabilidades, tecnologías, flujos de datos y mecanismos de procesamiento.

El objetivo es establecer una estructura que permita implementar una plataforma de integración y procesamiento de datos mantenible, reproducible y extensible.

### 1.2 Principios arquitectónicos

La arquitectura se fundamentará en los siguientes principios:

- Separación de responsabilidades.
- Modularidad.
- Reproducibilidad de procesos.
- Trazabilidad de los datos.
- Procesamiento incremental.
- Calidad desde la ingesta.
- Automatización.
- Escalabilidad progresiva.
- Independencia entre fuentes y destinos.
- Compatibilidad con las limitaciones del entorno gratuito de BigQuery Sandbox.

---

## 2. Vista general de la arquitectura

RetailFlow implementará una arquitectura de procesamiento por lotes (batch), organizada mediante una estrategia Medallion en el Data Lake local y un Data Warehouse dimensional en **Google BigQuery Sandbox**. El entorno de ingesta, Data Lake y orquestación será local y reproducible con Docker; BigQuery Sandbox será el único servicio cloud requerido para el Data Warehouse, sin dependencia de servicios cloud de pago. Azure será una evolución futura opcional y no una dependencia obligatoria.

El flujo general será:

**Olist → PostgreSQL / CSV / API → Python → Bronze → PySpark → Silver → Gold (Parquet) → Python → BigQuery staging → dbt-bigquery → modelo dimensional.**

Python será responsable de la extracción e ingesta hacia Bronze y de la transferencia de los datasets Gold hacia las tablas staging de BigQuery, incluyendo la preservación de snapshots históricos para SCD tipo 2. PySpark procesará y transformará el Data Lake desde Bronze hasta Gold. dbt-bigquery consumirá las tablas staging y construirá el modelo dimensional, sus pruebas y su documentación mediante reconstrucción SQL compatible con BigQuery Sandbox, sin `INSERT`, `UPDATE`, `DELETE` ni `MERGE`. Apache Airflow coordinará las tareas, dependencias y reintentos, sin sustituir a los motores de procesamiento.

### 2.1 Diagrama conceptual

```mermaid
flowchart TD
    subgraph OLIST["Dataset base Olist"]
        OL["Brazilian E-Commerce (Olist)<br/>CSV reales"]
    end

    subgraph SOURCES["Fuentes operacionales"]
        DB["PostgreSQL local<br/>retailflow_source<br/>Órdenes y líneas de venta"]
        CSV["CSV<br/>Productos y categorías"]
        API["REST API simulada<br/>Clientes"]
    end

    SYN["Datos sintéticos<br/>complementarios<br/>duplicados, errores, cambios"]

    subgraph INGESTION["Capa de ingesta"]
        PY["Python<br/>Extracción e ingesta"]
        META["Metadatos<br/>de ejecución y lotes"]
    end

    subgraph LAKE["Data Lake local - Medallion"]
        BR["Bronze<br/>Datos originales + metadatos"]
        SI["Silver<br/>Datos normalizados y validados"]
        REJ["Silver<br/>Registros rechazados"]
        GO["Gold en Parquet<br/>Datasets conformados vigentes"]
    end

    subgraph PROCESSING["Procesamiento del Data Lake"]
        SPARK_S["PySpark local<br/>Bronze → Silver"]
        SPARK_G["PySpark local<br/>Silver → Gold"]
    end

    subgraph ORCHESTRATION["Orquestación"]
        AF["Apache Airflow<br/>DAGs, dependencias y reintentos"]
    end

    subgraph WAREHOUSE["Data Warehouse - Google BigQuery Sandbox"]
        LOAD["Python<br/>Carga batch Gold → staging<br/>reemplazo + snapshots históricos"]
        STG["Tablas staging<br/>sales · sale_lines · categories<br/>customer_snapshots · product_snapshots"]
        DBT["dbt-bigquery<br/>SQL compatible: CREATE OR REPLACE<br/>+ funciones de ventana · sin DML/MERGE<br/>Modelo dimensional, SCD2, pruebas y documentación"]
        DWH["BigQuery Sandbox<br/>Modelo dimensional"]
    end

    BI["SQL / Power BI<br/>Consumo analítico"]

    OL --> DB
    OL --> CSV
    OL --> API
    SYN -.-> DB
    SYN -.-> CSV
    SYN -.-> API

    DB --> PY
    CSV --> PY
    API --> PY

    PY --> BR
    PY --> META

    BR --> SPARK_S
    SPARK_S --> SI
    SPARK_S --> REJ
    SI --> SPARK_G
    SPARK_G --> GO

    GO --> LOAD
    LOAD --> STG
    STG --> DBT
    DBT --> DWH
    DWH --> BI

    AF -.-> PY
    AF -.-> SPARK_S
    AF -.-> SPARK_G
    AF -.-> LOAD
    AF -.-> DBT
```

Airflow coordina la ejecución de los componentes; no sustituye a los motores de procesamiento. PySpark finaliza en Gold, Python transfiere los Parquet de Gold a staging en BigQuery y dbt-bigquery transforma staging en el modelo dimensional dentro de BigQuery Sandbox.

---

## 3. Componentes tecnológicos

### 3.1 Python — Ingesta y transferencia de datos

Responsabilidad:

- Conexión con bases de datos.
- Consumo de APIs REST.
- Lectura de archivos CSV.
- Validación inicial de estructuras.
- Escritura de datos en la capa Bronze.
- Registro de metadatos de extracción.
- Transferencia de los datasets conformados de Gold, almacenados en Parquet, hacia las tablas staging de BigQuery mediante cargas batch.
- Adición controlada de snapshots históricos de clientes y productos en staging para habilitar el historial SCD tipo 2 en dbt-bigquery.

La responsabilidad de Python en la ingesta termina al dejar los datos originales en Bronze junto con sus metadatos. En la transferencia, Python carga los Parquet de Gold en staging sin aplicar transformaciones de negocio ni construir el modelo dimensional; tampoco calcula versiones SCD, solo conserva los snapshots históricos observados con sus metadatos de lote. Las cargas batch no ejecutan `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.

Librerías propuestas:

- pandas.
- requests.
- SQLAlchemy.
- psycopg.
- PyArrow.
- google-cloud-bigquery.
- python-dotenv.

### 3.2 PostgreSQL — Fuente operacional simulada (Olist)

Se utilizará una única base de datos PostgreSQL local, `retailflow_source`, con credenciales propias:

- Contendrá las órdenes y líneas de venta de Olist importadas desde `olist_orders_dataset.csv` y `olist_order_items_dataset.csv`.
- Simulará el sistema operacional de la empresa minorista y será la fuente de ventas (cabecera y líneas de detalle).
- Añadirá las columnas de control `updated_at` necesarias para la extracción incremental, inicializadas de forma determinista en la carga histórica y actualizadas por los datos sintéticos complementarios.
- Mantendrá la clave compuesta (`sale_id`, `sale_line_id`) para las líneas de venta y conservará el importe total de la cabecera como dato de control.
- Importará `quantity = 1` por cada `order_item` de Olist, `price` como precio del producto y `freight_value` como flete separado; `line_amount` se calcula como `quantity × price` y no incluye flete.
- Enlazará cada venta con el cliente mediante `sales.customer_id`; cada `customer_id` corresponde a un registro de cliente de Olist y pertenece a un único `customer_unique_id`, que puede aparecer en varios pedidos.

PostgreSQL no almacenará el Data Warehouse. La separación operacional/analítica se establece entre PostgreSQL local (`retailflow_source`) y BigQuery Sandbox (`staging` y `retailflow_dwh`).

### 3.3 Google BigQuery Sandbox — Data Warehouse

BigQuery Sandbox se utilizará como Data Warehouse analítico, sin cuenta de facturación y con un proyecto de Google Cloud. Se propone organizar el warehouse en dos datasets: `staging` y `retailflow_dwh`.

**Limitaciones del entorno gratuito consideradas:**

| Limitación                                           | Implicación para el diseño                                                                 |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| Cuota de consultas de aproximadamente 1 TB por mes   | Los modelos se materializan y las consultas se optimizan para evitar escaneos repetidos.   |
| Almacenamiento activo de aproximadamente 10 GB       | Se limita el número de snapshots acumulados y se supervisa el tamaño de las tablas.        |
| Expiración automática de tablas a los 60 días        | El Data Warehouse es reproducible desde Gold; el historial SCD solo cubre el periodo retenido. |
| Sin DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`)      | Se usan snapshots históricos y reconstrucción SQL con tablas/vistas; no se usan modelos incrementales con `MERGE` ni snapshots de dbt. |
| Sin inserciones streaming                            | Todas las cargas son batch desde Python mediante trabajos de carga.                        |
| Sin características de pago (slots, BI Engine, etc.) | Los modelos y pruebas se diseñan para funcionar con recursos compartidos del sandbox.      |

**Adaptaciones de diseño:**

- **Cargas:** Python ejecuta trabajos batch desde Parquet. Para entidades de estado vigente (`staging.sales`, `staging.sale_lines`, `staging.categories`) usa reemplazo completo de tabla (`WRITE_TRUNCATE`). Para `staging.customer_snapshots` y `staging.product_snapshots` usa carga append-only (`WRITE_APPEND`) de snapshots históricos con metadatos de lote, ejecución y timestamp de snapshot. `WRITE_TRUNCATE` y `WRITE_APPEND` son disposiciones de trabajos de carga batch, no sentencias DML; no se ejecutan `INSERT`, `UPDATE`, `DELETE` ni `MERGE`, ni streaming.
- **Incrementalidad:** la extracción incremental con marcas de agua y el procesamiento Bronze–Silver–Gold permanecen en el entorno local con Python, PySpark y Airflow. En BigQuery no se emplean modelos incrementales con DML ni `MERGE`; dbt-bigquery construye vistas y tablas mediante `CREATE OR REPLACE TABLE`/`CREATE OR REPLACE VIEW` a partir de staging.
- **SCD tipo 2:** no se usan snapshots nativos de dbt ni modelos incrementales que requieran `INSERT`, `UPDATE`, `DELETE` o `MERGE`. Python conserva los snapshots históricos sucesivos de clientes y productos en staging; dbt-bigquery reconstruye las versiones históricas mediante SQL compatible (funciones de ventana y `CREATE OR REPLACE TABLE`), deduplicando reintentos por lote y clave de negocio.
- **Idempotencia:** cada carga batch es atómica por tabla; los reintentos de snapshots históricos se deduplican en dbt por (`batch_id`, clave de negocio). No existe transacción entre tablas de staging, por lo que dbt solo se ejecuta cuando todas las cargas han finalizado correctamente.
- **Expiración y retención:** las tablas del sandbox expiran a los 60 días; Gold y el Data Lake local permiten recargar el Data Warehouse, pero el historial SCD acumulado en staging se pierde al expirar. La conservación de historial más allá de 60 días queda como decisión pendiente.

### 3.4 Apache Airflow — Orquestación

Responsabilidad:

- Programar ejecuciones.
- Definir dependencias entre tareas.
- Controlar estados de ejecución.
- Configurar reintentos.
- Gestionar fechas de procesamiento.
- Permitir ejecuciones manuales y programadas.
- Registrar errores y resultados.

Los DAGs invocan los procesos de extracción, transferencia y carga de Python, los jobs de PySpark y los comandos de dbt-bigquery. Los jobs de PySpark se ejecutan mediante `spark-submit` en modo local dentro del entorno Docker; Airflow no ejecuta transformaciones en su propio proceso. Los extractores y las transformaciones permanecen implementados en módulos independientes. Airflow también coordina la carga batch a BigQuery y la ejecución de dbt-bigquery, pero no depende de servicios de pago ni de streaming.

### 3.5 Apache Spark (PySpark) — Procesamiento del Data Lake

Se utilizará PySpark para procesar y transformar los datos del Data Lake desde Bronze hasta Gold.

Responsabilidades:

- Lectura de los datos originales de Bronze.
- Limpieza, normalización y estandarización de los datos de Olist y de los datos sintéticos complementarios.
- Validación de reglas de negocio e integridad referencial.
- Detección y tratamiento de duplicados.
- Tratamiento de valores nulos y registros inválidos.
- Separación de registros rechazados con su trazabilidad.
- Transformaciones entre entidades, incluidas cabeceras y líneas de venta.
- Preparación de los datasets conformados de Gold en formato Parquet.
- Procesamiento incremental.
- Escritura de resultados en Silver y Gold.

**Ejecución local:** PySpark se ejecuta en modo `local[*]` dentro de un contenedor Docker, leyendo Bronze y escribiendo Silver y Gold sobre el volumen de datos compartido. No requiere un clúster externo.

**Límite de responsabilidad:** PySpark finaliza en la capa Gold del Data Lake. No construye el modelo dimensional ni ejecuta las transformaciones SQL del Data Warehouse; esas responsabilidades corresponden a Python en la transferencia y a dbt-bigquery en el Data Warehouse.

### 3.6 Parquet — Formato de almacenamiento

Se utilizará Apache Parquet como formato principal de almacenamiento del Data Lake.

Ventajas:

- Almacenamiento columnar.
- Compresión eficiente.
- Lectura selectiva de columnas.
- Compatibilidad con Spark.
- Adecuado para consultas analíticas.

Los archivos originales podrán conservarse en Bronze para mantener la trazabilidad de la información recibida. Los datasets conformados de Gold se almacenan en Parquet y constituyen la fuente de la transferencia de Python hacia las tablas staging de BigQuery.

### 3.7 dbt-bigquery — Transformaciones y modelo del Data Warehouse

Se utilizará dbt con adaptador `dbt-bigquery` para construir y documentar los modelos SQL del Data Warehouse en BigQuery Sandbox.

Responsabilidades:

- Consumir las tablas staging cargadas por Python (`staging.sales`, `staging.sale_lines`, `staging.categories`, `staging.customer_snapshots` y `staging.product_snapshots`).
- Definir modelos de transformación SQL y organizar sus dependencias.
- Construir las dimensiones, la tabla de hechos y la lógica de SCD tipo 2 para `dim_customer` y `dim_product`.
- Reconstruir el historial SCD tipo 2 a partir de los snapshots históricos de clientes y productos mediante SQL compatible con BigQuery Sandbox, sin usar `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.
- Implementar pruebas de calidad sobre el modelo del Data Warehouse.
- Documentar tablas, columnas, modelos y reglas de negocio implementadas.
- Operar con materializaciones `table` y `view` compatibles con BigQuery Sandbox, evitando modelos incrementales y snapshots que requieran DML.

**Límite de responsabilidad:** dbt-bigquery comienza en el BigQuery staging y no lee directamente los Parquet de Gold. No reimplementa la limpieza, deduplicación ni validación de integridad referencial que ya aplica PySpark en Silver. Las pruebas de dbt validan la integridad y consistencia del modelo dimensional, no duplican las reglas de calidad del Data Lake.

### 3.8 Docker — Entorno reproducible

Docker y Docker Compose serán el mecanismo principal para levantar el entorno local reproducible de la plataforma. La ingesta, el Data Lake y la orquestación no dependerán de servicios cloud de pago; BigQuery Sandbox se consume como servicio externo del Data Warehouse.

Componentes previstos:

- PostgreSQL local con la base operacional `retailflow_source`.
- Apache Airflow.
- Servicios de soporte de Airflow.
- Entorno de ejecución de Python.
- Entorno de ejecución de PySpark en modo local.
- Volumen compartido para el Data Lake, los CSV de Olist y los datos de trabajo.
- Servicios adicionales según las necesidades de procesamiento local.

BigQuery Sandbox no se ejecuta en Docker; se accede mediante credenciales configuradas por variables de entorno.

### 3.9 Azure — Evolución futura opcional

Azure se considera una evolución futura y no una dependencia obligatoria de la versión 0.5. El siguiente mapeo es orientativo y se evaluará únicamente después de validar el funcionamiento local con Docker y BigQuery Sandbox.

| Servicio                     | Responsabilidad                                    |
| ---------------------------- | -------------------------------------------------- |
| Azure Data Lake Storage Gen2 | Almacenamiento cloud                               |
| Azure Databricks             | Procesamiento Spark administrado                   |
| Azure Data Factory           | Integración y movimiento de datos, si se justifica |
| Azure Key Vault              | Gestión de secretos                                |
| Azure Monitor                | Monitoreo de infraestructura                       |

La incorporación de servicios Azure será opcional y no formará parte de los criterios de aceptación de la versión 0.5.

---

## 4. Arquitectura Medallion

### 4.1 Bronze Layer

Representa la primera capa del Data Lake.

**Responsabilidades:**

- Recibir los datos extraídos sin transformaciones de negocio.
- Preservar la información original y conservar los datos originales cuando sea posible.
- Registrar metadatos de ejecución: `source_name`, fecha y hora de ingesta (`ingestion_ts`), lote (`batch_id`), identificador de ejecución (`run_id`) y estado.
- Mantener trazabilidad histórica por lote.
- Conservar los archivos originales cuando sea necesario.

**Estructura propuesta:**

```
data/
└── bronze/
    ├── sales/
    │   └── ingestion_date=2026-01-01/
    ├── sale_lines/
    │   └── ingestion_date=2026-01-01/
    ├── products/
    │   └── ingestion_date=2026-01-01/
    ├── categories/
    │   └── ingestion_date=2026-01-01/
    └── customers/
        └── ingestion_date=2026-01-01/
```

Los nombres de directorios son ilustrativos, pero el esquema de particionamiento es común a todas las entidades: `ingestion_date=YYYY-MM-DD`. El lote y la ejecución se conservan como metadatos, no como particiones adicionales, para evitar una explosión de particiones.

**Regla principal:** los datos recibidos no deben modificarse mediante transformaciones destructivas. La base Olist y los datos sintéticos complementarios se preservan con su trazabilidad de origen.

### 4.2 Silver Layer

Representa la capa de datos depurados.

**Responsabilidades:**

- Estandarización de formatos y normalización de tipos.
- Tratamiento de valores nulos.
- Detección y tratamiento de duplicados.
- Aplicación de reglas de calidad y reglas de negocio.
- Validación de integridad referencial.
- Separación de registros inválidos y rechazados.
- Preparación de entidades integradas, incluidas cabeceras y líneas de venta.

**Estructura propuesta:**

```
data/
└── silver/
    ├── sales/
    ├── sale_lines/
    ├── products/
    ├── categories/
    ├── customers/
    └── rejected_records/
```

Los registros rechazados y los descartados por duplicidad deberán conservar el registro original, la fuente, el lote de ingesta y el motivo, además de la fecha de validación, la regla incumplida o el tipo de descarte y el identificador de ejecución.

Las reglas de normalización, deduplicación y validación se aplican una sola vez en esta capa y son la base para Gold y para el Data Warehouse. El detalle del tratamiento de duplicados se documenta en la sección 8.2.

### 4.3 Gold Layer

Representa la capa de datasets conformados preparados para análisis y consumo.

**Datasets conformados propuestos:**

```
data/
└── gold/
    ├── sales/
    ├── sale_lines/
    ├── products/
    ├── categories/
    └── customers/
```

Características:

- Los datasets se almacenan en formato Parquet.
- Contienen el estado conformado vigente de cada entidad.
- El historial de lotes permanece en Bronze y los rechazados o descartados en Silver.
- Constituyen el punto de entrega del procesamiento de PySpark y la entrada de la transferencia de Python hacia staging en BigQuery.
- Los agregados de negocio no se calculan en Gold: se construyen en el Data Warehouse con dbt para evitar duplicar lógica entre capas.
- Los snapshots sucesivos que requiere el SCD tipo 2 no se almacenan como historial en Gold: Python transfiere el estado vigente de clientes y productos a tablas staging append-only en BigQuery, y dbt-bigquery reconstruye el historial.
- El dataset Gold de productos integra `category_name` y `category_name_english` desde categorías; `staging.product_snapshots` conserva esos atributos en cada snapshot para que `dim_product` pueda rastrear cambios de categoría sin depender del estado actual de `staging.categories`.

### 4.4 Frontera entre el Data Lake y el Data Warehouse

| Etapa | Responsable | Entrada | Salida | Alcance |
| ----- | ----------- | ------- | ------ | ------- |
| Ingesta | Python | Fuentes operacionales construidas con Olist (PostgreSQL, CSV, API REST) y datos sintéticos complementarios | Bronze | Extracción, ingesta, metadatos de ejecución y trazabilidad |
| Procesamiento del Data Lake | PySpark en modo local | Bronze | Silver, rechazados y Gold en Parquet | Normalización, validación, deduplicación, integridad referencial, tratamiento de rechazados y datasets conformados |
| Transferencia Gold → staging | Python | Datasets Gold en Parquet | Tablas staging en BigQuery (`staging.sales`, `staging.sale_lines`, `staging.categories`, `staging.customer_snapshots`, `staging.product_snapshots`) | Carga batch idempotente, snapshots históricos append-only para SCD, métricas de transferencia y trazabilidad del lote |
| Transformación del Data Warehouse | dbt-bigquery | Tablas staging en BigQuery | Modelo dimensional en BigQuery (`retailflow_dwh`) | Transformaciones SQL compatibles, dimensiones, `fact_sales`, SCD tipo 2 desde snapshots históricos, pruebas y documentación, sin `INSERT`, `UPDATE`, `DELETE` ni `MERGE` |

Reglas de separación:

- El procesamiento de PySpark termina en Gold.
- Python transfiere los datos de Gold a staging sin aplicar transformaciones de negocio ni construir el modelo dimensional.
- Python no calcula versiones SCD: solo añade snapshots históricos de clientes y productos con metadatos de lote.
- dbt-bigquery comienza en las tablas staging de BigQuery y no repite la limpieza, deduplicación ni validación de Silver.
- dbt-bigquery no lee directamente los Parquet de Gold; únicamente consume las tablas staging cargadas por Python.

### 4.5 Flujo de transferencia Gold → staging → dbt-bigquery

1. PySpark escribe en Gold los datasets conformados vigentes en formato Parquet.
2. Al finalizar correctamente Gold, Airflow ejecuta la tarea de transferencia de Python.
3. Python lee los Parquet de Gold y carga las tablas staging de BigQuery mediante trabajos batch:
   - `staging.sales`: reemplazo completo (`WRITE_TRUNCATE`).
   - `staging.sale_lines`: reemplazo completo (`WRITE_TRUNCATE`).
   - `staging.categories`: reemplazo completo (`WRITE_TRUNCATE`).
   - `staging.customer_snapshots`: carga append-only (`WRITE_APPEND`) del snapshot histórico vigente de clientes con `batch_id`, `run_id` y `snapshot_ts`.
   - `staging.product_snapshots`: carga append-only (`WRITE_APPEND`) del snapshot histórico vigente de productos con `batch_id`, `run_id`, `snapshot_ts` y los atributos de categoría integrados (`category_id`, `category_name`, `category_name_english`).
4. La carga es idempotente a nivel de cada tabla: las tablas de estado vigente se reemplazan atómicamente y los reintentos de snapshots históricos se deduplican en dbt-bigquery por (`batch_id`, clave de negocio) y desempate determinista. Si una carga falla, no se ejecuta dbt-bigquery sobre un staging incompleto. Las cargas no ejecutan `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.
5. Python registra cantidad de registros transferidos, lote de origen, estado y resultado de la carga.
6. dbt-bigquery consume las tablas staging y reconstruye las dimensiones, la tabla de hechos y el historial SCD tipo 2 mediante SQL compatible con BigQuery Sandbox (`CREATE OR REPLACE TABLE`/`CREATE OR REPLACE VIEW` y funciones de ventana), sin `INSERT`, `UPDATE`, `DELETE` ni `MERGE`; luego ejecuta pruebas y documentación.

La transferencia no crea lógica SCD: el historial de versiones se construye en el Data Warehouse mediante dbt-bigquery a partir de los snapshots históricos append-only.

---

## 5. Diseño del procesamiento incremental

La plataforma implementará mecanismos para procesar únicamente los registros nuevos o modificados cuando sea posible.

### 5.1 Estrategia

Para fuentes que dispongan de una columna de actualización, se utilizará una marca de agua basada en `updated_at`. La estrategia se define por fuente y entidad:

| Fuente | Entidad | Estrategia | Clave de negocio | Marca de agua |
| ------ | ------- | ---------- | ---------------- | ------------- |
| PostgreSQL `retailflow_source` (Olist) | `sales` | Incremental | `sale_id` | `updated_at` |
| PostgreSQL `retailflow_source` (Olist) | `sale_lines` | Incremental | (`sale_id`, `sale_line_id`) | `updated_at` |
| CSV (Olist) | `products` | Incremental | `product_id` | `updated_at` |
| CSV (Olist) | `categories` | Snapshot completo | `category_id` | No aplica |
| API REST (Olist) | `customers` | Incremental | `customer_id` (origen); `customer_unique_id` (clave de `dim_customer`) | `updated_at` |

En las fuentes derivadas de Olist, `updated_at` es una columna de control operacional añadida durante la importación/preparación. La carga histórica base se procesa como carga inicial y los datos sintéticos complementarios introducen altas y modificaciones con `updated_at` creciente.

Las entidades con `updated_at` se extraen filtrando por la última marca de agua confirmada. `categories` se extrae completa en cada ejecución y se resuelve por clave en Silver mediante deduplicación determinista.

Flujo propuesto:

1. Consultar la última marca de agua confirmada para la fuente y entidad.
2. Obtener los registros nuevos o modificados desde ese punto, tanto en cabeceras como en líneas de venta cuando aplique.
3. Extraer un nuevo lote.
4. Registrar los metadatos del lote.
5. Almacenar la información en Bronze.
6. Procesar, deduplicar y validar los registros en Silver.
7. Actualizar Gold y transferir a staging en BigQuery cuando corresponda, incluyendo el snapshot vigente de clientes y productos para SCD.
8. Confirmar la nueva marca de agua únicamente después de completar correctamente las operaciones correspondientes de la entidad con watermark.

Se contemplarán solapamientos temporales para evitar perder actualizaciones cercanas al límite de extracción. Los datos sintéticos complementarios deberán simular altas y modificaciones con `updated_at` creciente para que la extracción incremental y el historial SCD tipo 2 sean verificables sobre la base Olist.

**Adaptación a BigQuery Sandbox:** la incrementalidad de extracción y del Data Lake local no cambia. En BigQuery, las tablas staging de estado vigente y los modelos dbt se reconstruyen por reemplazo completo, y los snapshots históricos SCD se acumulan mediante cargas append-only deduplicadas en dbt. No se ejecutan `INSERT`, `UPDATE`, `DELETE` ni `MERGE`, ni actualizaciones incrementales de filas en BigQuery; la reconstrucción SQL usa `CREATE OR REPLACE TABLE`/`CREATE OR REPLACE VIEW` y funciones de ventana.

### 5.2 Idempotencia

Los procesos deberán soportar reejecuciones.

Para ello se considerarán:

- Identificadores de lote y ejecución.
- Claves de negocio de cada entidad.
- Operaciones de escritura controladas: reemplazo atómico de tablas staging de estado vigente (`WRITE_TRUNCATE`) y deduplicación de snapshots históricos append-only en dbt.
- Deduplicación determinista en Silver.
- Reprocesamiento seguro de particiones de Bronze y de la carga Gold → staging.
- Modelos dbt idempotentes materializados mediante `CREATE OR REPLACE TABLE`/`CREATE OR REPLACE VIEW`, sin `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.
- Reconstrucción determinista del historial SCD tipo 2 a partir de snapshots históricos deduplicados mediante SQL compatible con funciones de ventana.
- Confirmación de checkpoints únicamente tras completar la ejecución.

La reejecución de un mismo lote no debe generar duplicados en Silver, Gold, staging ni en el modelo dimensional. El reprocesamiento puede iniciarse desde Bronze para regenerar Silver, Gold, staging y el modelo del Data Warehouse.

### 5.3 Control de ejecuciones

Se implementará un registro de ejecuciones con información como:

| Campo             | Descripción                |
| ----------------- | -------------------------- |
| run\_id           | Identificador de ejecución |
| pipeline\_name    | Nombre del pipeline        |
| source\_name      | Fuente de datos            |
| started\_at       | Inicio                     |
| finished\_at      | Finalización               |
| records\_read     | Registros leídos           |
| records\_written  | Registros escritos         |
| records\_rejected | Registros rechazados       |
| status            | Estado                     |
| error\_message    | Error registrado           |

Se mantendrá además un registro de marcas de agua por fuente y entidad:

| Campo             | Descripción                          |
| ----------------- | ------------------------------------ |
| pipeline\_name    | Nombre del pipeline                  |
| source\_name      | Fuente de datos                      |
| entity\_name      | Entidad extraída                     |
| watermark\_column | Columna utilizada como marca de agua |
| last\_watermark   | Último valor confirmado              |
| batch\_id         | Lote asociado a la confirmación      |
| updated\_at       | Fecha de actualización del registro  |

### 5.4 Retención y reprocesamiento

- **Bronze:** se conserva durante toda la vida del proyecto en la versión local, sin purga automática.
- **Silver y Gold:** mantienen el estado depurado y conformado vigente; pueden regenerarse desde Bronze.
- **Registros rechazados y descartados:** se conservan con su trazabilidad de origen, lote, motivo y ejecución.
- **Staging de estado vigente:** se recalcula desde Gold mediante reemplazo completo de tabla.
- **Snapshots históricos SCD en staging:** se acumulan por ejecución; BigQuery Sandbox los elimina automáticamente a los 60 días. El historial SCD en BigQuery queda limitado a los snapshots retenidos.
- **Data Warehouse:** conserva el historial SCD dentro del periodo de retención del sandbox; los reprocesamientos son idempotentes y no duplican hechos ni versiones de dimensión. El modelo se reconstruye con SQL compatible sin `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.
- **Reprocesamiento:** puede ejecutarse por lote o por rango de `ingestion_date` en Bronze, propagando el recálculo a Silver, Gold, staging y dbt-bigquery.
- **Retención más allá de 60 días:** el Data Warehouse puede recargarse desde Gold, pero la reconstrucción del historial SCD anterior a la expiración requiere una estrategia adicional de conservación de snapshots, pendiente de definición.
- **Azure futuro:** las políticas de ciclo de vida y retención en almacenamiento cloud se definirán al evaluar la evolución a Azure.

---

## 6. Orquestación de pipelines

Apache Airflow administrará el flujo de ejecución.

### 6.1 DAG principal

Nombre propuesto: `retailflow_daily_pipeline`.

Flujo conceptual:

```
flowchart TD
    A["Inicio del pipeline"]
    B["Extracción PostgreSQL<br/>retailflow_source (órdenes y líneas de Olist)"]
    C["Extracción CSV<br/>productos y categorías de Olist"]
    D["Extracción REST API<br/>clientes de Olist"]
    E["Ingesta y registro en Bronze<br/>datos originales + metadatos"]
    F["PySpark local Silver<br/>normalización, deduplicación, validación y rechazados"]
    G["PySpark local Gold<br/>datasets conformados en Parquet"]
    H["Python<br/>carga batch Gold → staging en BigQuery<br/>reemplazo + snapshots históricos append-only"]
    I["dbt-bigquery<br/>SQL compatible sin DML/MERGE<br/>dimensiones, fact_sales, SCD2, pruebas y documentación"]
    J["Validación final"]
    K["Pipeline completado"]

    A --> B
    A --> C
    A --> D

    B --> E
    C --> E
    D --> E

    E --> F
    F --> G
    G --> H
    H --> I
    I --> J
    J --> K
```

### 6.2 Gestión de errores

El pipeline deberá contemplar:

- Reintentos configurables.
- Registro de excepciones.
- Identificación de tareas fallidas.
- Notificaciones o alertas en etapas posteriores.
- Posibilidad de reejecución controlada.
- Conservación de metadatos de ejecución.
- Protección ante fallos parciales en la carga a BigQuery: no ejecutar dbt-bigquery si alguna carga de staging no finalizó correctamente.

---

## 7. Diseño del Data Warehouse

Se utilizará un esquema estrella en BigQuery Sandbox para organizar la información comercial.

### 7.1 Tabla de hechos

**fact_sales**

**Grano:** una fila por línea de detalle de venta (`sale_id` + `sale_line_id`). No una fila por venta ni por cabecera.

| Campo           | Descripción                                                              |
| --------------- | ------------------------------------------------------------------------ |
| sales\_key      | Clave sustituta de la línea de venta en el Data Warehouse                |
| sale\_id        | Identificador operacional de la venta (dimensión degenerada)             |
| sale\_line\_id  | Identificador operacional de la línea de venta                           |
| sale\_status    | Estado de la venta (atributo degenerado proveniente de la cabecera)      |
| customer\_key   | Clave de la versión de cliente vigente en la fecha de la venta           |
| product\_key    | Clave de la versión de producto vigente en la fecha de la venta          |
| date\_key       | Clave de fecha                                                            |
| quantity        | Cantidad vendida (1 por cada `order_item` de Olist)                      |
| price           | Precio del producto (`price` de Olist), sin incluir flete                |
| freight\_value  | Valor del flete de la línea (`freight_value` de Olist), separado del precio |
| line\_amount    | Importe de producto de la línea (`quantity` × `price`); no incluye flete |

Decisiones de coherencia con las fuentes:

- dbt-bigquery construye `fact_sales` a partir de `staging.sales` y `staging.sale_lines`.
- La cabecera de venta (`sales`) aporta `sale_id`, `customer_id`, `sale_date` y `status`; las líneas (`sale_lines`) aportan `sale_line_id`, `product_id`, `quantity`, `price`, `freight_value` y `line_amount`.
- `total_amount` de la cabecera no se almacena en `fact_sales` para evitar dobles conteos; se valida en Silver contra la suma de `line_amount` más `freight_value` de sus líneas.
- `line_amount` contiene únicamente el importe de producto (`quantity × price`) y no mezcla precio con flete. El flete se conserva en `freight_value` como medida separada para los análisis.
- La cabecera no genera filas de hechos independientes. Los análisis a nivel de venta se obtienen agregando las líneas por `sale_id`; el flete puede agregarse por separado.
- `sale_status` conserva el catálogo validado de estados de Olist y permite filtrar las ventas según el criterio analítico requerido.
- Relación pedidos-clientes: `sales.customer_id` identifica el registro de cliente de la orden y referencia a `customers.customer_id`; cada `customer_id` pertenece a un único `customer_unique_id`, y un mismo `customer_unique_id` puede estar asociado a varios `customer_id` de distintos pedidos. `customer_key` se resuelve desde `customer_unique_id` y la versión vigente de `dim_customer`; la correspondencia `customer_id → customer_unique_id` se obtiene de los snapshots históricos de clientes en staging.

### 7.2 Dimensiones

**dim_customer (SCD tipo 2)**

- customer_key.
- customer_unique_id (clave de negocio).
- customer_id (identificador de origen).
- zip_code_prefix.
- city.
- state.
- valid_from.
- valid_to.
- is_current.

**dim_product (SCD tipo 2)**

- product_key.
- product_id.
- category_id.
- category_name.
- category_name_english.
- product_name_length.
- product_description_length.
- product_photos_qty.
- product_weight_g.
- product_length_cm.
- product_height_cm.
- product_width_cm.
- valid_from.
- valid_to.
- is_current.

**dim_date**

- date_key.
- full_date.
- day.
- month.
- quarter.
- year.

Reglas de historial y vigencia:

- `dim_customer` y `dim_product` implementan SCD tipo 2 mediante dbt-bigquery a partir de `staging.customer_snapshots` y `staging.product_snapshots`. Cada versión de una entidad recibe una nueva clave sustituta (`customer_key` o `product_key`), mientras que la clave de negocio se repite entre versiones.
- Claves:
  - Clientes: `customer_unique_id` es la clave de negocio de `dim_customer`. `customer_id` es el identificador de origen de la orden y se conserva en la dimensión y en staging para enlazar `sales` con el cliente. Cada pedido referencia un `customer_id`; cada `customer_id` pertenece a un único `customer_unique_id`; un mismo `customer_unique_id` puede tener varios `customer_id` en pedidos distintos.
  - Productos: `product_id`.
- Si un `customer_unique_id` presenta varios `customer_id` en un mismo snapshot, se resuelve una única observación por `customer_unique_id` con un desempate determinista sobre `customer_id` y metadatos de lote, conservando el `customer_id` seleccionado como identificador de origen de esa versión. Si los atributos rastreados difieren entre esos registros, se registra una incidencia de calidad. La correspondencia completa de todos los `customer_id` se conserva en staging para resolver el enlace de los pedidos.
- Atributos rastreados propuestos, sujetos a validación de negocio:
  - Clientes: `zip_code_prefix`, `city`, `state`. `customer_id` no es un atributo rastreado, sino el identificador de origen.
  - Productos: `category_id`, `category_name`, `category_name_english`, `product_name_length`, `product_description_length`, `product_photos_qty`, `product_weight_g`, `product_length_cm`, `product_height_cm`, `product_width_cm`.
- Se crea una nueva versión cuando cambia al menos uno de los atributos rastreados entre snapshots sucesivos. Para productos, los atributos de categoría se toman del snapshot histórico de productos (`staging.product_snapshots`), que los incluye integrados en el momento de la observación; `staging.categories` se usa como referencia del estado vigente y validación, no para reescribir el historial.
- dbt-bigquery deduplica primero los snapshots históricos append-only por (`batch_id`, clave de negocio) y desempate determinista, y luego ordena las observaciones para detectar cambios mediante funciones de ventana. La reconstrucción usa SQL compatible con BigQuery Sandbox (`CREATE OR REPLACE TABLE` y funciones de ventana); no se ejecutan `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.
- `valid_from` toma el `updated_at` de la versión de origen; `snapshot_ts` se conserva como evidencia de observación. `valid_to` toma el `valid_from` de la versión siguiente y queda nulo en la versión vigente. `is_current` es verdadero únicamente en la versión vigente.
- Ante igualdad de `updated_at`, se aplica el mismo desempate determinista definido para la deduplicación.
- `fact_sales` resuelve `customer_key` y `product_key` usando la versión vigente en `sale_date`: `valid_from <= sale_date` y (`valid_to` es nulo o `sale_date < valid_to`).
- Los casos de ventas sin una versión de dimensión aplicable se registran como incidencia de calidad y requieren una regla de negocio para su tratamiento.
- `dim_date` se genera a partir del rango de fechas presentes en las ventas.

Las dimensiones se construyen con dbt-bigquery a partir de las tablas staging de snapshots de clientes y productos, la tabla staging de categorías y las fechas derivadas de las ventas. La tabla de hechos se relaciona con las dimensiones mediante claves sustitutas. Todos los modelos se materializan como tablas o vistas que puedan reconstruirse con `CREATE OR REPLACE` dentro de BigQuery Sandbox.

---

## 8. Calidad de datos

La calidad se evaluará en diferentes etapas.

### 8.1 Catálogo de estados y reglas propuestas

**Catálogo de estados válidos de venta (`sales.status`, proveniente de Olist):**

| Estado | Descripción | Tratamiento |
| ------ | ----------- | ----------- |
| `created` | Orden creada | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |
| `approved` | Pago aprobado | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |
| `invoiced` | Orden facturada | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |
| `processing` | Orden en preparación | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |
| `shipped` | Orden enviada | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |
| `delivered` | Orden entregada | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |
| `unavailable` | Orden no disponible | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |
| `canceled` | Orden cancelada | Se conserva con trazabilidad y se expone en `fact_sales.sale_status` |

El estado se conserva como `sale_status` en `fact_sales`; las consultas analíticas deciden qué estados incluyen en cada indicador. Este catálogo es una propuesta inicial sujeta a validación de negocio.

**Clasificación de reglas:** las reglas críticas rechazan el registro y lo envían a `rejected_records`. Las reglas de advertencia conservan el registro, registran la incidencia y generan métricas de calidad.

**Reglas generales:**

- `updated_at` nulo en ventas, líneas de venta, productos y clientes: crítico, porque se utiliza para incrementalidad y deduplicación.
- Campos descriptivos opcionales nulos, como `customers.city`, `customers.state` o `categories.category_name_english`: advertencia, sin imputaciones arbitrarias.

**Ventas (cabecera `sales`):**

- `sale_id` nulo o duplicado: crítico.
- `customer_id` nulo o inexistente: crítico.
- `sale_date` nula o inválida: crítico.
- `status` fuera del catálogo de estados válidos de Olist: crítico.
- `total_amount` negativo: crítico.
- `total_amount` inconsistente con la suma de `line_amount` más `freight_value` de sus líneas: advertencia.

**Líneas de venta (`sale_lines`):**

- (`sale_id`, `sale_line_id`) nula o duplicada: crítico.
- `sale_id` nulo o inexistente en la cabecera: crítico.
- `product_id` nulo o inexistente: crítico.
- `quantity` menor o igual que cero: crítico. En líneas provenientes de Olist, `quantity` distinto de 1 es crítico; solo los datos sintéticos de prueba pueden contener valores distintos para ejercitar la regla.
- `price` negativo: crítico.
- `freight_value` negativo: crítico.
- `line_amount` negativo o inconsistente con `quantity` × `price`: crítico; si `line_amount` incorpora el flete, se considera inconsistente porque debe contener solo el importe de producto.

**Productos:**

- `product_id` nulo o duplicado: crítico.
- `category_id` nulo o inexistente: crítico.
- `product_name_length`, `product_description_length` o `product_photos_qty` negativos: crítico.
- `product_weight_g`, `product_length_cm`, `product_height_cm` o `product_width_cm` negativos: crítico.
- Atributos descriptivos opcionales nulos: advertencia.

**Categorías:**

- `category_id` nulo o duplicado: crítico.
- `category_name` vacío: crítico.
- `category_name_english` nulo: advertencia.

**Clientes:**

- `customer_id` nulo o duplicado: crítico.
- `customer_unique_id` nulo: crítico.
- `customer_id` asociado a más de un `customer_unique_id` en un mismo snapshot o entre lotes: crítico, por ambigüedad en la relación pedido-cliente.
- `city` o `state` nulos: advertencia.
- `zip_code_prefix` nulo o con formato inválido: advertencia.
- Un mismo `customer_unique_id` puede aparecer en varios `customer_id`; no se considera duplicado por clave de negocio de cliente ni de `dim_customer`.
- Si un `customer_unique_id` presenta varios `customer_id` con atributos rastreados distintos en un snapshot, se registra una advertencia y se aplica el desempate determinista definido para la dimensión.

### 8.2 Tratamiento de problemas de calidad

Los problemas de calidad se detectan y resuelven en la capa Silver mediante PySpark. Los registros que incumplen reglas críticas se rechazan y se conservan en `rejected_records`; los que incumplen reglas de advertencia se mantienen y se registran como incidencias.

**Duplicados:**

- Primero se identifican los **duplicados exactos**: registros con todos los campos de negocio idénticos dentro de un mismo lote o entre lotes. Se conserva un único registro y los demás se descartan.
- Luego se identifican los **duplicados por clave de negocio**: registros con la misma clave de negocio y contenido distinto. Para cada clave se conserva una única versión vigente y las demás se descartan.
- El orden de prioridad para elegir la versión conservada es determinista:
  1. `updated_at` descendente, con nulos al final.
  2. `ingestion_ts` descendente.
  3. `batch_id` descendente en orden lexicográfico.
  4. `record_hash` ascendente, donde `record_hash` es un hash SHA-256 calculado sobre una representación canónica de las columnas de negocio.
- En entidades sin `updated_at`, como `categories`, la prioridad se resuelve con `ingestion_ts`, `batch_id` y `record_hash`.
- Las claves de negocio son `sale_id` para `sales`, (`sale_id`, `sale_line_id`) para `sale_lines`, `product_id` para `products`, `category_id` para `categories` y `customer_id` para `customers`. Para la dimensión de clientes, la clave de negocio del SCD es `customer_unique_id`, que puede repetirse en varios `customer_id`.
- Los registros descartados se conservan en `rejected_records` con el tipo de descarte (`duplicate_exact` o `duplicate_business_key`), la clave de la versión conservada y el motivo.
- Los descartes se registran además en las métricas de calidad.

**Valores nulos:**

- Los campos obligatorios nulos según las reglas críticas se rechazan.
- Los campos descriptivos opcionales nulos se conservan y se registran como advertencia, sin imputaciones arbitrarias.
- Una cabecera sin `sale_id` o una línea sin `sale_id` o sin `product_id` se rechaza.

**Referencias inexistentes:**

- Una venta con `customer_id` inexistente o una línea con `sale_id` o `product_id` inexistente se rechaza y no se propaga a Gold. Todo `customer_id` debe existir en clientes y resolver a un único `customer_unique_id`.
- Una línea con un `product_id` cuyo producto fue rechazado por categoría inexistente también se rechaza por integridad referencial.
- Un producto con `category_id` inexistente o nulo se rechaza.
- La validación de integridad referencial se realiza en Silver considerando todas las entidades del lote y las ya persistidas.

**Valores inválidos:**

- Cantidades no positivas, precios o importes negativos, fletes negativos, fechas inválidas, estados fuera del catálogo y valores fuera de dominio se rechazan cuando la regla es crítica.
- Los totales de cabecera inconsistentes con la suma de líneas y fletes se conservan y se registran como advertencia.

**Registros rechazados y descartados:**

Los registros rechazados y descartados se almacenarán en `rejected_records` y conservarán:

- Registro original.
- Fuente de origen.
- Lote de ingesta.
- Fecha de ingesta y fecha de validación.
- Regla incumplida o tipo de descarte.
- Descripción o motivo del rechazo o descarte.
- Identificador de ejecución.
- Referencia a la versión conservada cuando corresponda.

Las reglas de advertencia no descartan el registro y generan métricas de calidad y trazabilidad de la incidencia.

---

## 9. Seguridad y configuración

La configuración sensible no deberá almacenarse en el repositorio.

Se utilizarán:

- Variables de entorno.
- Archivo `.env` excluido de Git.
- Archivo `.env.example` sin credenciales.
- Roles y permisos de base de datos para PostgreSQL local.
- Credenciales de BigQuery mediante cuenta de servicio o autenticación de aplicación por defecto, con permisos mínimos sobre los datasets del proyecto Sandbox.
- Exclusión de archivos de credenciales de Google Cloud del repositorio.
- Gestión segura de secretos en Azure Key Vault durante la evolución futura a Azure.

---

## 10. Observabilidad y rendimiento

La plataforma deberá registrar métricas técnicas y funcionales.

### 10.1 Métricas de procesamiento

- Duración de extracción.
- Duración de transformación.
- Duración de transferencia a staging en BigQuery.
- Duración de carga en BigQuery.
- Cantidad de registros leídos.
- Cantidad de registros escritos.
- Cantidad de registros transferidos a staging.
- Cantidad de registros rechazados.
- Cantidad de duplicados exactos y por clave descartados.
- Tamaño de archivos generados.
- Velocidad de procesamiento.
- Bytes y filas cargadas en BigQuery por tabla.
- Bytes procesados por consultas y ejecuciones de dbt-bigquery, para vigilar la cuota de BigQuery Sandbox.
- Cantidad de snapshots acumulados y tamaño estimado de staging.

### 10.2 Métricas de calidad

- Porcentaje de registros válidos.
- Cantidad de duplicados exactos.
- Cantidad de duplicados por clave de negocio.
- Cantidad de valores nulos.
- Incumplimientos de reglas críticas.
- Cantidad de advertencias.
- Integridad referencial.

### 10.3 Evaluación de rendimiento

Se realizarán pruebas comparativas entre:

- Carga completa.
- Carga incremental.
- CSV frente a Parquet.
- Consultas sin optimización frente a consultas optimizadas.
- Diferentes volúmenes de procesamiento.
- Reconstrucción completa del modelo en BigQuery frente a consultas sobre modelos materializados.

Los resultados se documentarán mediante benchmarks reproducibles.

---

## 11. Estructura lógica del proyecto

```
RetailFlow/
│
├── docs/
│   ├── requirements.md
│   ├── architecture.md
│   ├── data-dictionary.md
│   └── decisions/
│
├── infrastructure/
│   ├── docker/
│   └── sql/
│
├── data/
│   ├── source/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── src/
│   ├── ingestion/
│   ├── transfer/
│   ├── transformations/
│   ├── quality/
│   └── common/
│
├── airflow/
│   └── dags/
│
├── dbt/
│
├── tests/
│   ├── unit/
│   └── integration/
│
├── benchmarks/
│
├── scripts/
│
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

La estructura definitiva podrá evolucionar durante la implementación.

---

## 12. Estrategia de implementación

El proyecto se desarrollará de manera incremental.

**Etapa 1:** preparación de los CSV reales de Olist, importación de órdenes y líneas en PostgreSQL `retailflow_source`, preparación de CSV de productos/categorías y de la API simulada de clientes, y generación de datos sintéticos complementarios con duplicados, errores y modificaciones.

**Etapa 2:** extracción e ingesta con Python, marcas de agua y Bronze particionado.

**Etapa 3:** implementación del Data Lake y procesamiento PySpark local: Silver con deduplicación, calidad y rechazados; Gold en Parquet.

**Etapa 4:** configuración de BigQuery Sandbox (proyecto sin facturación, datasets `staging` y `retailflow_dwh`) y transferencia de Gold a staging mediante Python con cargas batch, reemplazo de tablas vigentes y snapshots históricos append-only de clientes y productos.

**Etapa 5:** construcción del Data Warehouse con dbt-bigquery: dimensiones SCD tipo 2 desde snapshots históricos, `fact_sales`, pruebas y documentación, mediante SQL compatible sin `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.

**Etapa 6:** automatización y orquestación con Airflow, incluyendo dependencias, reintentos e integración con PySpark local, carga batch a BigQuery y dbt-bigquery.

**Etapa 7:** pruebas, calidad, rendimiento, observabilidad, control de cuotas de BigQuery Sandbox y validación de reprocesamientos.

**Etapa 8:** documentación y publicación del portafolio. El mapeo de evolución futura a Azure es opcional y no bloqueante.

---

## 13. Decisiones pendientes de validación

La arquitectura de la versión 0.5 está definida para iniciar la implementación con la base Olist y BigQuery Sandbox. Quedan como validaciones de negocio o parámetros no bloqueantes:

1. Rango temporal y volumen de los datos sintéticos complementarios sobre la base Olist, incluyendo las fechas simuladas de modificación y el número de snapshots históricos necesarios para probar SCD tipo 2.
2. Confirmación de negocio del catálogo de estados de venta de Olist (`created`, `approved`, `invoiced`, `processing`, `shipped`, `delivered`, `unavailable`, `canceled`) y de su inclusión en indicadores analíticos.
3. Confirmación de los atributos rastreados con SCD tipo 2, de la regla de negocio para ventas sin una versión histórica de dimensión aplicable y del tratamiento cuando un `customer_unique_id` presenta varios `customer_id` con atributos distintos en un mismo snapshot.
4. Estrategia de conservación del historial SCD más allá de la expiración de 60 días de BigQuery Sandbox y del límite de 10 GB de almacenamiento (por ejemplo, mantener snapshots compactados, exportar historial o habilitar facturación en una evolución posterior).
5. Definición del proyecto, datasets y ubicación de BigQuery Sandbox, así como las políticas de expiración y control de la cuota mensual de consultas.
6. Criterio exacto para asignar `category_id` deterministas y tratamiento de productos de Olist sin categoría asignada.
7. Selección y costos de los servicios Azure para la evolución futura, que no es obligatoria ni bloqueante para la versión 0.5.

Estas decisiones deberán documentarse conforme avance la implementación; las propuestas actuales permiten trabajar con valores iniciales explícitos en los documentos.

---

**Fin del documento.**
