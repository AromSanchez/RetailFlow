# RetailFlow

RetailFlow es un proyecto de ingeniería de datos batch orientado a integrar, procesar, validar y publicar información comercial para su análisis.

La plataforma toma como base el dataset público **Brazilian E-Commerce (Olist)** y lo complementa con datos sintéticos controlados para probar escenarios de calidad, incrementalidad e historial de cambios.

## Objetivo

Construir un pipeline reproducible y trazable que permita:

- Integrar datos desde PostgreSQL, archivos CSV y una API REST simulada.
- Almacenar los datos originales en una capa Bronze con metadatos de ejecución.
- Procesar, limpiar, validar y deduplicar los datos mediante PySpark en las capas Silver y Gold.
- Transferir los datasets conformados de Gold en formato Parquet hacia tablas staging en BigQuery.
- Construir un modelo dimensional con dbt-bigquery, incluyendo dimensiones con historial SCD tipo 2.
- Orquestar el flujo completo mediante Apache Airflow.
- Operar dentro de las limitaciones gratuitas de Google BigQuery Sandbox.

## Flujo general

```text
Olist → PostgreSQL / CSV / API → Python → Bronze → PySpark → Silver → Gold (Parquet) → Python → BigQuery staging → dbt-bigquery → modelo dimensional
```

### Fuentes de datos

- **PostgreSQL `retailflow_source`:** órdenes y líneas de venta importadas desde Olist.
- **CSV:** productos y categorías derivados de Olist.
- **API REST simulada:** clientes de Olist.
- **Datos sintéticos complementarios:** duplicados, errores, modificaciones, incrementalidad y SCD tipo 2.

### Capas y componentes

- **Bronze:** datos originales y metadatos de ingesta.
- **Silver:** datos normalizados, validados, deduplicados y registros rechazados.
- **Gold:** datasets conformados vigentes en Parquet.
- **BigQuery staging:** tablas de estado vigente y snapshots históricos para SCD tipo 2.
- **BigQuery Sandbox / dbt-bigquery:** modelo dimensional, pruebas y documentación.
- **Apache Airflow:** orquestación de tareas, dependencias y reintentos.

## Documentación

- [Requisitos de software](docs/requirements.md) — versión 0.5.
- [Arquitectura de software](docs/architecture.md) — versión 0.5.

## Estado del proyecto

Esta es la estructura inicial del repositorio. Por el momento solo contiene la documentación de requisitos y arquitectura; la implementación de los componentes se desarrollará en etapas posteriores.

## Alcance de la primera versión

La primera versión se enfoca en un pipeline batch local reproducible con Docker para la ingesta, el Data Lake y la orquestación, utilizando Google BigQuery Sandbox como Data Warehouse analítico. No incluye aplicaciones web, sistemas POS, modelos de Machine Learning ni servicios cloud de pago.
