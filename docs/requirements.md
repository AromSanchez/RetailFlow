# RetailFlow — Documento de Requisitos de Software

**Proyecto:** RetailFlow  
**Versión:** 0.5  
**Estado:** Borrador para revisión  
**Tipo:** Plataforma de Ingeniería de Datos  
**Enfoque:** Integración, procesamiento y almacenamiento de datos comerciales.

---

## 1. Introducción

### 1.1 Propósito

RetailFlow es una plataforma de ingeniería de datos diseñada para integrar, procesar, validar y centralizar información proveniente de diferentes fuentes de datos de una empresa minorista.

El sistema permitirá construir pipelines ETL/ELT automatizados capaces de transformar datos operacionales en información estructurada y confiable para su posterior análisis.

El proyecto busca demostrar competencias en extracción de datos, procesamiento distribuido, almacenamiento columnar, orquestación de procesos, modelado dimensional y calidad de datos.

### 1.2 Problema identificado

Las empresas minoristas suelen gestionar información mediante diferentes sistemas y formatos, generando problemas como:

- Información distribuida entre bases de datos, archivos y servicios externos.
- Registros duplicados e inconsistencias entre fuentes.
- Procesos manuales de consolidación de información.
- Dificultad para mantener datos históricos.
- Ausencia de mecanismos centralizados de validación.
- Procesos de actualización poco eficientes.
- Falta de trazabilidad sobre la ejecución de procesos de integración.

RetailFlow busca resolver estos problemas mediante una arquitectura centralizada de procesamiento de datos.

### 1.3 Objetivo general

Diseñar e implementar una plataforma de ingeniería de datos que automatice la integración, transformación, validación y publicación de información comercial mediante pipelines reproducibles, escalables y monitoreables.

### 1.4 Objetivos específicos

- Utilizar el dataset público **Brazilian E-Commerce (Olist)** como base real de información comercial del proyecto.
- Integrar información proveniente de múltiples fuentes heterogéneas, construidas a partir de los CSV de Olist y complementadas con datos sintéticos controlados.
- Automatizar la extracción, ingesta y transferencia de datos mediante Python.
- Implementar almacenamiento estructurado utilizando formatos columnares.
- Construir una arquitectura Medallion para organizar los datos del Data Lake.
- Procesar y transformar el Data Lake mediante PySpark, desde Bronze hasta Gold.
- Implementar procesamiento incremental para optimizar cargas de información.
- Garantizar la calidad e integridad de los datos, incluido el tratamiento trazable de registros rechazados y descartados.
- Automatizar dependencias, ejecuciones y reintentos mediante Apache Airflow.
- Construir el modelo dimensional y las transformaciones SQL del Data Warehouse mediante dbt-bigquery.
- Incorporar historial de cambios en las dimensiones de clientes y productos mediante SCD tipo 2, adaptado a las limitaciones de BigQuery Sandbox.
- Utilizar PostgreSQL como fuente operacional simulada, importando allí las órdenes y líneas de venta de Olist.
- Utilizar Google BigQuery Sandbox como Data Warehouse analítico, adaptando cargas, incrementalidad y SCD tipo 2 a su entorno gratuito.
- Priorizar un entorno local reproducible con Docker para la ingesta, el Data Lake y la orquestación, sin dependencia de servicios cloud de pago.
- Medir el rendimiento y confiabilidad de los pipelines.

---

## 2. Alcance del proyecto

### 2.1 Funcionalidades incluidas

RetailFlow contemplará los siguientes componentes:

**A. Integración de fuentes de datos**

- Importación de las órdenes y líneas de venta de Olist en la base de datos operacional PostgreSQL `retailflow_source`, diferenciando cabeceras de venta y líneas de detalle.
- Extracción de productos y categorías desde archivos CSV derivados de los datos de productos y categorías de Olist.
- Consumo de información de clientes mediante una API REST simulada que expone los datos de clientes de Olist.
- Generación de datos sintéticos complementarios para probar duplicados, errores, modificaciones, incrementalidad y SCD tipo 2.
- Registro de metadatos asociados a cada proceso de extracción.

**B. Ingesta y almacenamiento**

- Almacenamiento de datos originales en la capa Bronze del Data Lake.
- Conservación de información histórica y de los archivos originales cuando sea posible.
- Conversión de archivos a formato Parquet cuando corresponda.
- Organización de archivos mediante particionamiento coherente por fecha de ingesta.
- Identificación de lotes y fechas de procesamiento.
- Registro de fuente, fecha de ingesta, lote e identificador de ejecución en Bronze.

**C. Procesamiento y transformación**

- Limpieza, normalización y validación del Data Lake mediante PySpark.
- Detección y tratamiento de registros duplicados exactos y duplicados por clave de negocio.
- Priorización de versiones vigentes mediante `updated_at` y desempate determinista.
- Tratamiento de valores nulos.
- Validación de reglas de negocio e integridad referencial.
- Integración de información entre diferentes fuentes, incluida la correspondencia entre órdenes, líneas, productos, categorías y clientes de Olist.
- Tratamiento y separación de registros inválidos con trazabilidad de origen, lote y motivo.
- Conservación de trazabilidad de los registros descartados por duplicidad.
- Preparación de datasets conformados en la capa Gold.
- Procesamiento incremental.

**D. Calidad de datos**

- Validación de campos obligatorios.
- Validación de tipos de datos.
- Detección de duplicados exactos y por clave de negocio.
- Validación de integridad referencial.
- Identificación de registros inválidos.
- Clasificación de reglas críticas y reglas de advertencia.
- Separación de registros rechazados conservando su origen, lote de ingesta y motivo del rechazo.
- Generación de métricas de calidad.

**E. Orquestación**

- Automatización de pipelines mediante Apache Airflow.
- Invocación orquestada de tareas de Python, PySpark en modo local y dbt-bigquery.
- Definición de dependencias entre tareas.
- Programación de ejecuciones.
- Configuración de reintentos.
- Registro de errores y resultados.
- Recuperación de ejecuciones fallidas.

**F. Data Warehouse**

- Transferencia de los datasets conformados de Gold, almacenados en Parquet, hacia tablas staging en Google BigQuery mediante Python y cargas batch.
- Diseño de un modelo dimensional alineado con la cabecera y las líneas de venta de Olist.
- Construcción de tablas de hechos y dimensiones en BigQuery Sandbox.
- Implementación de dimensiones con historial de cambios SCD tipo 2 para clientes y productos, adaptada para operar sin `MERGE` ni DML y dentro de los límites del entorno gratuito.
- Implementación de transformaciones SQL mediante dbt-bigquery sobre las tablas staging.
- Pruebas de calidad y documentación del Data Warehouse mediante dbt.
- Publicación de datasets conformados en Gold y de modelos dimensionales en el Data Warehouse de BigQuery Sandbox.
- Exposición de información mediante consultas SQL.
- Documentación y control de las limitaciones de BigQuery Sandbox: cuota de consultas, almacenamiento, expiración de tablas y ausencia de DML/streaming.

**G. Monitoreo y evaluación**

- Medición del tiempo de ejecución.
- Registro de cantidad de registros procesados.
- Medición de registros rechazados.
- Seguimiento de ejecuciones exitosas y fallidas.
- Comparación de procesamiento completo e incremental.
- Seguimiento del volumen de datos cargados y consultados en BigQuery Sandbox.

### 2.2 Fuera del alcance

La primera versión no contempla:

- Desarrollo de una aplicación web comercial.
- Desarrollo de un sistema POS.
- Predicción de ventas mediante Machine Learning.
- Entrenamiento de modelos de inteligencia artificial.
- Procesamiento de datos personales o financieros reales no anonimizados. Olist es un dataset público y anonimizado.
- Implementación de una infraestructura empresarial de alta disponibilidad.
- Integración con sistemas ERP comerciales reales.
- Dependencia de servicios cloud de pago, clústeres administrados o streaming. BigQuery Sandbox es el único servicio cloud previsto para el Data Warehouse; Azure queda como evolución futura opcional y no bloqueante.

---

## 3. Fuentes de datos

La plataforma utilizará tres fuentes operacionales construidas a partir del dataset público **Brazilian E-Commerce (Olist)**, complementadas con datos sintéticos controlados.

### 3.1 Fuente 1: Base de datos PostgreSQL `retailflow_source` (Olist)

**Base de datos:** `retailflow_source` (sistema operacional simulado en PostgreSQL local).

**Origen:** órdenes y líneas de venta de Olist, importadas desde:

- `olist_orders_dataset.csv` (órdenes).
- `olist_order_items_dataset.csv` (líneas de detalle de cada orden).

**Entidades:** Ventas (cabecera) y líneas de detalle de venta.

La importación en PostgreSQL debe diferenciar la cabecera de la venta y sus líneas de detalle para reflejar el modelo operacional y permitir un grano transaccional correcto en el Data Warehouse.

El campo `status` de la cabecera conserva el estado de la orden de Olist, normalizado al catálogo de estados válidos: `created`, `approved`, `invoiced`, `processing`, `shipped`, `delivered`, `unavailable` y `canceled`. Este catálogo se considera una propuesta inicial sujeta a validación de negocio.

Olist no proporciona una columna `updated_at`. Por ello, la importación operacional añade `updated_at` como columna de control, inicializada de forma determinista para la carga histórica base y actualizada por los datos sintéticos complementarios para simular modificaciones posteriores, extracción incremental, deduplicación y SCD tipo 2. El campo `updated_at` es obligatorio en cabeceras y líneas para la extracción incremental y la deduplicación.

**Cabecera de venta (`sales`)**

| Campo         | Tipo          | Descripción                                                     |
| ------------- | ------------- | --------------------------------------------------------------- |
| sale\_id      | VARCHAR(32)   | Identificador de venta (`order_id` de Olist)                    |
| customer\_id  | VARCHAR(32)   | Identificador del cliente en la orden (`customer_id` de Olist)  |
| sale\_date    | TIMESTAMP     | Fecha de venta (`order_purchase_timestamp` de Olist)            |
| status        | VARCHAR       | Estado de la venta (`order_status` de Olist)                    |
| total\_amount | NUMERIC       | Importe total de la venta (suma de líneas y fletes)             |
| updated\_at   | TIMESTAMP     | Última actualización (columna de control operacional)           |

**Línea de detalle de venta (`sale_lines`)**

| Campo            | Tipo        | Descripción                                                                 |
| ---------------- | ----------- | --------------------------------------------------------------------------- |
| sale\_line\_id   | INTEGER     | Identificador de la línea dentro de la venta (`order_item_id` de Olist)     |
| sale\_id         | VARCHAR(32) | Identificador de la venta (referencia a `sales`)                            |
| product\_id      | VARCHAR(32) | Identificador del producto (`product_id` de Olist)                          |
| quantity         | INTEGER     | Siempre 1 por cada `order_item` de Olist (cada fila de ítem equivale a una unidad); valores distintos solo en datos sintéticos para probar reglas de calidad |
| price            | NUMERIC     | Precio del producto (`price` de Olist), sin incluir flete                   |
| freight\_value   | NUMERIC     | Valor del flete de la línea (`freight_value` de Olist), separado del precio |
| line\_amount     | NUMERIC     | Importe de producto de la línea (`quantity` × `price`); no incluye flete    |
| updated\_at      | TIMESTAMP   | Última actualización de la línea (columna de control operacional)           |

La clave de negocio de la línea es compuesta: (`sale_id`, `sale_line_id`). La cabecera conserva el importe total de la venta como dato de control; el detalle es la fuente del grano transaccional. La consistencia entre `sales.total_amount` y la suma de `sale_lines.line_amount` más `sale_lines.freight_value` de sus líneas se valida en la capa Silver.

`line_amount` representa únicamente el importe de producto y no mezcla precio con flete. El flete se mantiene en `freight_value` como columna separada en ventas, Data Warehouse y análisis. Para las líneas provenientes de Olist, `quantity` es siempre 1 porque cada `order_item` corresponde a una unidad; los datos sintéticos podrán introducir valores inválidos únicamente con fines de prueba de calidad.

La fuente deberá permitir simular modificaciones posteriores a la creación de registros, tanto en cabeceras como en líneas, para evaluar mecanismos de extracción incremental.

### 3.2 Fuente 2: Archivos CSV (productos y categorías de Olist)

**Entidades:** Productos y categorías.

Los CSV de productos y categorías se construyen a partir de:

- `olist_products_dataset.csv` (productos).
- `product_category_name_translation.csv` (traducción de categorías).

La preparación de estos CSV añade `category_id` como identificador determinista de categoría y `updated_at` como columna de control operacional, ya que los archivos originales de Olist no los incluyen.

Campos propuestos para productos:

| Campo                         | Tipo        | Descripción                                              |
| ----------------------------- | ----------- | -------------------------------------------------------- |
| product\_id                   | VARCHAR(32) | Identificador del producto (`product_id` de Olist)       |
| category\_id                  | INTEGER     | Categoría (derivada de `product_category_name`)          |
| product\_name\_length         | INTEGER     | Longitud del nombre del producto                         |
| product\_description\_length  | INTEGER     | Longitud de la descripción del producto                  |
| product\_photos\_qty          | INTEGER     | Cantidad de fotografías                                  |
| product\_weight\_g            | NUMERIC     | Peso en gramos                                           |
| product\_length\_cm           | NUMERIC     | Largo en centímetros                                     |
| product\_height\_cm           | NUMERIC     | Alto en centímetros                                      |
| product\_width\_cm            | NUMERIC     | Ancho en centímetros                                     |
| updated\_at                   | TIMESTAMP   | Última actualización (columna de control operacional)    |

Campos propuestos para categorías:

| Campo                    | Tipo        | Descripción                                                       |
| ------------------------ | ----------- | ----------------------------------------------------------------- |
| category\_id             | INTEGER     | Identificador determinista de la categoría                        |
| category\_name           | VARCHAR     | Nombre de categoría en portugués (`product_category_name`)        |
| category\_name\_english  | VARCHAR     | Nombre de categoría en inglés (traducción de Olist)               |

Los CSV incluirán los datos reales de Olist y podrán recibir registros sintéticos complementarios con inconsistencias controladas para probar los mecanismos de calidad. Los productos de Olist sin categoría asignada se tratan según las reglas de calidad definidas en el documento de arquitectura.

### 3.3 Fuente 3: API REST (clientes de Olist)

**Entidad:** Clientes.

La API REST simulada expone los datos de clientes de Olist, construidos a partir de `olist_order_customers_dataset.csv`.

Campos propuestos:

| Campo                  | Tipo        | Descripción                                                        |
| ---------------------- | ----------- | ------------------------------------------------------------------ |
| customer\_id           | VARCHAR(32) | Identificador de origen del cliente en la orden (`customer_id` de Olist); se conserva como identificador de origen |
| customer\_unique\_id   | VARCHAR(32) | Identificador estable de la persona (`customer_unique_id` de Olist); clave de negocio de `dim_customer` |
| zip\_code\_prefix      | VARCHAR(10) | Prefijo de código postal                                           |
| city                   | VARCHAR     | Ciudad                                                             |
| state                  | VARCHAR(2)  | Estado                                                             |
| updated\_at            | TIMESTAMP   | Última actualización (columna de control operacional)              |

**Relación entre pedidos y clientes:** cada pedido (`sales`) referencia un `customer_id` de Olist. Cada `customer_id` corresponde a un registro de cliente asociado a una orden y pertenece a un único `customer_unique_id`; un mismo `customer_unique_id` puede tener varios `customer_id` a lo largo de sus pedidos. Por ello, `customer_unique_id` es la clave de negocio de `dim_customer` y agrupa el historial de la persona, mientras que `customer_id` se conserva como identificador de origen y se utiliza para enlazar `sales` con el cliente.

Olist no proporciona nombres, correos electrónicos ni fechas de registro en su dataset de clientes; por ello estos campos no forman parte del modelo. La API permitirá evaluar la extracción mediante solicitudes HTTP y simular modificaciones posteriores mediante `updated_at` y datos sintéticos complementarios.

### 3.4 Generación de datos sintéticos complementarios

Los datos sintéticos son complementarios y no sustituyen la base real de Olist. Su finalidad es ejercitar mecanismos que el dataset histórico de Olist, al ser una foto estática sin `updated_at` propio, no permite probar por sí solo.

Los datos sintéticos deberán:

- Añadirse o superponerse de forma controlada sobre las fuentes operacionales construidas con Olist, manteniendo coherencia con los identificadores y relaciones existentes de clientes, productos, categorías, ventas y líneas de venta.
- Incluir registros duplicados exactos y duplicados por clave de negocio.
- Incluir registros válidos y registros defectuosos para ejercitar las reglas de calidad.
- Simular altas y modificaciones posteriores mediante `updated_at` creciente, de forma que sea posible evaluar la extracción incremental, la deduplicación y el historial SCD tipo 2.
- Incluir modificaciones de atributos rastreados de clientes y productos para generar nuevas versiones en las dimensiones SCD tipo 2.
- Cubrir un rango temporal y un volumen suficientes para las pruebas; el rango y el volumen exactos quedan sujetos a validación.

---

## 4. Arquitectura de almacenamiento

Se utilizará el patrón Medallion para organizar los datos del Data Lake.

### 4.1 Bronze Layer

Responsabilidad: almacenar los datos originales provenientes de las fuentes, junto con los metadatos de ejecución necesarios para su trazabilidad.

Características:

- Conservar los datos recibidos sin transformaciones de negocio ni modificaciones destructivas.
- Conservar los datos originales cuando sea posible, manteniendo el formato de origen o una copia fiel en Parquet.
- Registrar fuente, fecha de ingesta, lote e identificador de ejecución.
- Mantener trazabilidad por lote.
- Aplicar un particionamiento coherente por fecha de ingesta (`ingestion_date`) en todas las entidades, manteniendo el lote y la ejecución como metadatos.

### 4.2 Silver Layer

Responsabilidad: almacenar información normalizada, validada y depurada, con integridad referencial y trazabilidad de los registros inválidos y descartados.

Características:

- Normalización de tipos de datos, fechas y formatos.
- Deduplicación diferenciando duplicados exactos y duplicados por clave de negocio.
- Priorización de registros por `updated_at` y aplicación de un desempate determinista.
- Trazabilidad de los registros descartados por duplicidad.
- Tratamiento de valores nulos.
- Validación de reglas de negocio y clasificación de reglas críticas frente a advertencias.
- Validación de integridad referencial entre entidades.
- Separación de registros rechazados conservando el registro original, la fuente, el lote de ingesta y el motivo del rechazo.
- Integración de entidades relacionadas, incluidas cabeceras de venta y líneas de detalle.
- Generación de métricas de calidad.

### 4.3 Gold Layer

Responsabilidad: proporcionar datasets conformados y preparados para el análisis y consumo, almacenados en formato Parquet.

Datasets conformados propuestos:

- Ventas (cabeceras).
- Líneas de venta.
- Productos.
- Categorías.
- Clientes.

Los datasets Gold representan el estado conformado vigente de cada entidad, son el punto de entrega del procesamiento de PySpark y la entrada para la transferencia hacia el Data Warehouse. El dataset Gold de productos integra `category_name` y `category_name_english` desde categorías para conservar los atributos de categoría en cada snapshot histórico. Los agregados de negocio se construyen en el Data Warehouse mediante dbt para evitar duplicar lógica entre capas.

### 4.4 Data Warehouse en Google BigQuery Sandbox

El Data Warehouse se implementa en **Google BigQuery Sandbox**, dentro de un proyecto de Google Cloud sin cuenta de facturación, con datasets separados para staging y modelo dimensional (propuesta: `staging` y `retailflow_dwh`).

- Python carga los datasets conformados de Gold, almacenados en Parquet, mediante trabajos de carga batch en BigQuery.
- La transferencia no aplica transformaciones de negocio ni construye el modelo dimensional.
- Las entidades transaccionales y de snapshot completo se cargan en staging mediante reemplazo completo de tabla (`WRITE_TRUNCATE`): `staging.sales`, `staging.sale_lines` y `staging.categories`.
- Para clientes y productos, Python mantiene tablas staging de snapshots históricos append-only (`staging.customer_snapshots` y `staging.product_snapshots`), añadiendo en cada ejecución el snapshot vigente de Gold con metadatos de lote y de snapshot. `staging.product_snapshots` incluye `category_id`, `category_name` y `category_name_english` vigentes en el momento del snapshot, de modo que el historial de categorías de cada producto no dependa del estado actual de `staging.categories`. Estas tablas son la entrada para reconstruir el historial SCD tipo 2 en dbt.
- dbt-bigquery consume las tablas staging y construye el modelo dimensional, las pruebas y la documentación del Data Warehouse.
- `fact_sales` tiene grano de una fila por línea de venta y conserva el estado de la venta como atributo degenerado. `price`, `freight_value` y `line_amount` se mantienen separados; `line_amount` solo contiene el importe de producto.
- La cabecera de venta no se duplica a nivel de línea ni genera filas de hechos independientes; los importes totales se obtienen agregando las líneas y el flete se analiza por separado.
- `dim_customer` implementa SCD tipo 2 con `customer_unique_id` como clave de negocio y conserva `customer_id` como identificador de origen. `dim_product` implementa SCD tipo 2 con `product_id` como clave de negocio. Ambos se construyen a partir de los snapshots históricos de staging, conservando el historial de cambios y la vigencia de cada versión; `dim_date` aporta el contexto temporal.
- La resolución de las claves de dimensión en `fact_sales` utiliza la versión vigente en la fecha de la venta: para clientes, `sales.customer_id` se corresponde con `customer_unique_id` y luego con la versión vigente de `dim_customer`.

**Limitaciones de BigQuery Sandbox consideradas:**

- No requiere cuenta de facturación, pero impone cuotas gratuitas: aproximadamente 1 TB de consultas por mes y 10 GB de almacenamiento activo, sujetos a las condiciones vigentes de Google Cloud.
- Las tablas expiran automáticamente a los 60 días.
- No admite DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`) ni inserciones streaming.
- No se dispone de características avanzadas de pago, ranuras reservadas ni integraciones que requieran facturación.

**Adaptaciones al entorno gratuito:**

- **Cargas:** solo cargas batch desde Python; sin streaming. Las tablas de estado vigente se reemplazan con `WRITE_TRUNCATE` y los snapshots históricos se acumulan con `WRITE_APPEND`; ambas son disposiciones de trabajos de carga batch, no sentencias DML. El sistema no ejecuta `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.
- **Incrementalidad:** la extracción incremental, marcas de agua, Bronze, Silver y Gold se mantienen en el entorno local con Python, PySpark y Airflow. En BigQuery no se usan modelos incrementales con `MERGE` ni DML; dbt-bigquery materializa tablas y vistas mediante `CREATE OR REPLACE TABLE`/`CREATE OR REPLACE VIEW` y reconstruye los modelos a partir de staging.
- **SCD tipo 2:** no se usan snapshots de dbt ni modelos incrementales que requieran `INSERT`, `UPDATE`, `DELETE` o `MERGE`. El historial se reconstruye en SQL compatible en dbt-bigquery a partir de los snapshots históricos de staging, deduplicando reintentos y calculando versiones, `valid_from`, `valid_to` e `is_current` con funciones de ventana sobre tablas materializadas mediante `CREATE OR REPLACE TABLE`.
- **Almacenamiento y cuota:** se controla el volumen de snapshots y las consultas para permanecer dentro de los 10 GB y 1 TB mensuales; los modelos se materializan para evitar escaneos repetidos.
- **Expiración a 60 días:** el Data Lake local y Gold son la fuente reproducible del Data Warehouse; la pérdida de tablas por expiración se mitiga recargando desde Gold, con la limitación de que el historial SCD basado en snapshots en BigQuery solo cubre el periodo retenido. La retención histórica más allá de 60 días queda como decisión pendiente.

---

## 5. Procesamiento incremental

La plataforma deberá evitar reprocesar innecesariamente toda la información histórica.

Para ello:

- Se utilizará `updated_at` como marca de agua cuando la fuente lo proporcione. En la base Olist, `updated_at` es una columna de control añadida en la capa operacional simulada.
- La estrategia se definirá por fuente y entidad: ventas, líneas de venta, productos y clientes se extraen de forma incremental mediante `updated_at`; categorías se extraen como snapshot completo al no disponer de esa marca.
- Se identificarán altas y modificaciones en cada entidad fuente, incluidas cabeceras y líneas de venta.
- Se registrará el estado de cada extracción.
- Se controlará la última marca de agua procesada por fuente y entidad.
- Se contemplará la repetición segura de lotes y el reprocesamiento controlado.
- Se prevendrán duplicados mediante claves de negocio, identificadores de lote y deduplicación determinista.
- Se aplicará solapamiento temporal en las ventanas de extracción para no perder actualizaciones cercanas al límite.
- La incrementalidad se aplica en la extracción y en el Data Lake local. En BigQuery Sandbox, la carga a staging y la reconstrucción de modelos por dbt operan sin DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`), según lo descrito en la sección 4.4.

El procesamiento deberá evitar pérdidas de información cuando una ejecución falle. La marca de agua se confirmará únicamente después de completar correctamente las etapas correspondientes del lote.

---

## 6. Requisitos funcionales

| Código | Requisito                                                                   |
| ------ | --------------------------------------------------------------------------- |
| RF-01  | El sistema deberá importar las órdenes y líneas de venta de Olist en PostgreSQL `retailflow_source` y extraerlas desde esa base operacional simulada. |
| RF-02  | El sistema deberá consumir información de clientes de Olist desde una API REST simulada. |
| RF-03  | El sistema deberá procesar productos y categorías desde archivos CSV derivados de Olist. |
| RF-04  | El sistema deberá almacenar los datos originales y sus metadatos de fuente, fecha, lote y ejecución. |
| RF-05  | El sistema deberá organizar los datos del Data Lake mediante capas Bronze, Silver y Gold. |
| RF-06  | El sistema deberá procesar y transformar el Data Lake utilizando PySpark, desde Bronze hasta Gold. |
| RF-07  | El sistema deberá detectar y tratar duplicados exactos y por clave de negocio, nulos, inválidos y referencias inexistentes. |
| RF-08  | El sistema deberá generar métricas de calidad.                              |
| RF-09  | El sistema deberá soportar procesamiento incremental con `updated_at` como marca de agua cuando corresponda. |
| RF-10  | El sistema deberá automatizar los procesos mediante Airflow.                |
| RF-11  | El sistema deberá permitir reintentar tareas fallidas.                      |
| RF-12  | El sistema deberá generar datasets conformados en Gold, almacenados en Parquet, y el modelo dimensional en BigQuery. |
| RF-13  | El sistema deberá almacenar métricas de ejecución.                          |
| RF-14  | El sistema deberá permitir evaluar el rendimiento de los pipelines.         |
| RF-15  | El sistema deberá construir el modelo dimensional y las transformaciones SQL del Data Warehouse mediante dbt-bigquery. |
| RF-16  | El sistema deberá probar y documentar el Data Warehouse mediante dbt.       |
| RF-17  | Los registros rechazados deberán conservar su origen, lote de ingesta y motivo del rechazo. |
| RF-18  | El sistema deberá transferir los datasets Gold en Parquet a tablas staging en BigQuery mediante Python y cargas batch. |
| RF-19  | El sistema deberá implementar SCD tipo 2 para `dim_customer` (clave de negocio `customer_unique_id`, con `customer_id` como identificador de origen) y `dim_product`, compatible con BigQuery Sandbox y sin depender de `INSERT`, `UPDATE`, `DELETE` ni `MERGE`. |
| RF-20  | El sistema deberá priorizar duplicados por `updated_at` y aplicar un desempate determinista. |
| RF-21  | El sistema deberá conservar la trazabilidad de los registros descartados por duplicidad. |
| RF-22  | El sistema deberá ejecutarse en un entorno local reproducible con Docker para ingesta, Data Lake y orquestación, con PySpark en modo local, utilizando BigQuery Sandbox como Data Warehouse. |
| RF-23  | El sistema deberá generar y aplicar datos sintéticos complementarios para probar duplicados, errores, modificaciones, incrementalidad y SCD tipo 2 sobre la base Olist. |
| RF-24  | El sistema deberá operar dentro de las limitaciones de BigQuery Sandbox, sin streaming ni DML, y registrar el volumen de datos y consultas utilizado. |

---

## 7. Requisitos no funcionales

**RNF-01 — Reproducibilidad**

Los procesos deberán poder ejecutarse nuevamente sin generar duplicaciones indebidas ni inconsistencias.

**RNF-02 — Integridad**

Las transformaciones deberán preservar las reglas de negocio y relaciones entre entidades.

**RNF-03 — Trazabilidad**

Cada lote deberá permitir identificar su origen, fecha de procesamiento, cantidad de registros y resultado. Los registros rechazados y descartados deberán conservar su trazabilidad de origen, lote y motivo.

**RNF-04 — Mantenibilidad**

El código deberá organizarse en módulos independientes y reutilizables.

**RNF-05 — Observabilidad**

Las ejecuciones deberán generar registros suficientes para identificar errores y evaluar rendimiento.

**RNF-06 — Escalabilidad**

La arquitectura deberá permitir incorporar nuevas fuentes y aumentar los volúmenes de información dentro de las limitaciones del entorno gratuito.

**RNF-07 — Seguridad**

Las credenciales deberán mantenerse fuera del código fuente y utilizar variables de entorno o mecanismos seguros de gestión de secretos, incluidas las credenciales de BigQuery.

**RNF-08 — Portabilidad**

El entorno de ingesta, Data Lake y orquestación deberá poder reproducirse mediante Docker y Docker Compose. PySpark se ejecutará en modo local y Airflow orquestará su ejecución. El Data Warehouse utilizará Google BigQuery Sandbox sin dependencia de servicios cloud de pago; Azure será una evolución futura opcional.

**RNF-09 — Separación de responsabilidades**

El procesamiento del Data Lake (PySpark) deberá finalizar en la capa Gold. Python transferirá los datasets Gold en Parquet a las tablas staging de BigQuery, y dbt-bigquery construirá el modelo dimensional sin duplicar las reglas ya aplicadas en el Data Lake.

**RNF-10 — Separación operacional y analítica**

PostgreSQL `retailflow_source` será la fuente operacional simulada local y BigQuery Sandbox será el Data Warehouse analítico. Ambos entornos mantendrán configuraciones y credenciales independientes; el Data Warehouse no escribirá en la fuente operacional.

**RNF-11 — Compatibilidad con BigQuery Sandbox**

Las cargas, modelos y transformaciones del Data Warehouse deberán funcionar sin DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`), sin streaming y dentro de las cuotas de almacenamiento y consultas del entorno gratuito, usando cargas batch, snapshots históricos y reconstrucción de modelos mediante SQL compatible con `CREATE OR REPLACE TABLE`/`CREATE OR REPLACE VIEW`.

---

## 8. Indicadores de éxito

Los siguientes valores representan objetivos experimentales iniciales, no resultados garantizados.

| Indicador                                          | Objetivo                                      |
| -------------------------------------------------- | --------------------------------------------- |
| Fuentes integradas                                 | 3                                             |
| Dataset base                                       | Olist completo (órdenes, líneas, productos, categorías y clientes) |
| Registros procesados                               | ≥ 100,000 (base Olist + datos sintéticos)     |
| Reducción del tiempo mediante cargas incrementales | ≥ 50%                                         |
| Integridad de registros críticos                   | 100%                                          |
| Duplicados no detectados en datasets de prueba     | 0                                             |
| Ejecuciones exitosas en pruebas controladas        | ≥ 99%                                         |
| Recuperación ante fallos                           | Demostrada                                    |
| Costo del Data Warehouse                           | 0 (BigQuery Sandbox)                          |

Los indicadores se calcularán mediante experimentos reproducibles y se documentarán en el repositorio.

---

## 9. Entregables

1. Documento de requisitos.
2. Documento de arquitectura.
3. Diccionario de datos.
4. Scripts de generación de datos sintéticos complementarios.
5. Base de datos operacional PostgreSQL `retailflow_source` con órdenes y líneas de Olist y datos sintéticos complementarios.
6. Procesos de extracción e ingesta con Python.
7. Data Lake con arquitectura Medallion y datasets Gold en Parquet.
8. Pipelines de procesamiento y transformación del Data Lake con PySpark en modo local.
9. DAGs de Apache Airflow.
10. Procesos de transferencia de Gold a staging en BigQuery mediante Python.
11. Data Warehouse dimensional en BigQuery Sandbox, incluidas tablas staging, snapshots SCD y modelo dimensional con SCD tipo 2.
12. Modelos, pruebas y documentación dbt-bigquery.
13. Pruebas automatizadas.
14. Informe de rendimiento y calidad, incluido el consumo dentro de BigQuery Sandbox.
15. Mapeo de evolución futura a Azure, opcional y no bloqueante.
16. Documentación técnica y README.

---

## 10. Criterios de aceptación

El proyecto se considerará funcionalmente completo cuando:

- Las tres fuentes de datos construidas a partir de Olist puedan integrarse correctamente.
- Los datos sintéticos complementarios permitan probar duplicados, errores, modificaciones, incrementalidad y SCD tipo 2, manteniendo coherencia con la base Olist.
- Los datos originales puedan conservarse cuando sea posible y rastrearse con fuente, fecha, lote e identificador de ejecución.
- Las capas Bronze, Silver y Gold estén implementadas en el Data Lake, con particionamiento coherente por fecha de ingesta en Bronze y datasets conformados en Gold almacenados en Parquet.
- Los duplicados exactos y por clave de negocio se traten de forma diferenciada, priorizando `updated_at` y con desempate determinista.
- Los registros rechazados y descartados conserven su origen, lote de ingesta, motivo y trazabilidad.
- El modelo de ventas diferencie cabeceras y líneas de detalle, y `fact_sales` tenga grano de una fila por línea de venta.
- `quantity` sea 1 en cada línea proveniente de Olist, `price` represente el precio del producto, `freight_value` el flete, y `line_amount` contenga solo el importe de producto sin mezclar flete.
- `dim_customer` utilice `customer_unique_id` como clave de negocio y conserve `customer_id` como identificador de origen, manteniendo la relación entre pedidos y clientes.
- Los procesos de transformación produzcan resultados consistentes.
- Las cargas incrementales por fuente y entidad funcionen correctamente y permitan reprocesamientos sin duplicados.
- Python transfiera los datasets Gold en Parquet a las tablas staging de BigQuery mediante cargas batch.
- Airflow pueda ejecutar y monitorear el pipeline completo en el entorno local, incluyendo la ejecución de PySpark, la transferencia a staging en BigQuery y dbt-bigquery.
- El Data Warehouse, construido mediante dbt-bigquery en BigQuery Sandbox, permita realizar consultas analíticas e incluya SCD tipo 2 en `dim_customer` y `dim_product` usando snapshots históricos y reconstrucción SQL compatible, sin usar `INSERT`, `UPDATE`, `DELETE` ni `MERGE`.
- Las cargas y modelos funcionen dentro de las limitaciones de BigQuery Sandbox y el consumo quede documentado.
- PostgreSQL `retailflow_source` y BigQuery permanezcan como entornos independientes.
- El entorno local completo pueda reproducirse con Docker sin depender de servicios cloud de pago; BigQuery Sandbox es el único servicio cloud requerido para el Data Warehouse.
- Existan pruebas automatizadas y resultados de benchmarks.
- La documentación permita reproducir el entorno y ejecutar la plataforma.

---

**Fin del documento.**
