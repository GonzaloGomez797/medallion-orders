# Medallion de pedidos con Airflow y DuckDB

[![Medallion checks](https://github.com/GonzaloGomez797/medallion-orders/actions/workflows/ci.yml/badge.svg)](https://github.com/GonzaloGomez797/medallion-orders/actions/workflows/ci.yml)

Proyecto de portafolio de Gonzalo Gómez. Un DAG diario toma un CSV de pedidos sintéticos, conserva el lote en Bronze, depura y deduplica en Silver, y publica en Gold una tabla de ventas por día y canal. Los controles de calidad se ejecutan antes de reemplazar la última instantánea disponible.

## Flujo de datos

```mermaid
flowchart LR
    A[CSV de pedidos] --> B[Bronze: lote original]
    B --> S[Silver: pedidos tipados y deduplicados]
    S --> Q[Silver: cuarentena con motivo]
    S --> G[Gold: ventas por día y canal]
    G --> V[Conciliación y contrato]
    V --> P[Publicación de instantánea DuckDB]
```

| Capa | Tabla | Qué puedes verificar |
| --- | --- | --- |
| Bronze | `bronze.orders_raw` | Valores originales como texto y posición en el CSV. |
| Silver | `silver.orders` | Tipos, reglas de negocio y última versión válida por pedido. |
| Silver | `silver.rejected_orders` | Filas inválidas y versiones reemplazadas con motivo. |
| Gold | `gold.daily_sales` | Pedidos, pedidos entregados, ingresos entregados y ticket promedio por fecha y canal. |
| Auditoría | `ops.pipeline_audit` | Huella del CSV, versión del contrato y conteos conciliados. |

El lote de ejemplo contiene **13 filas**. Silver conserva **10 pedidos válidos**, registra **2 filas inválidas** y descarta **1 versión reemplazada**. Gold suma **S/ 380.50** de pedidos entregados. Las ventas del canal web del 1 de febrero son **S/ 200.00** sobre **2 pedidos entregados**, con un ticket promedio de **S/ 100.00**.

## Ejecutar el pipeline

Requiere Python 3.12. En un entorno virtual activo, desde la raíz:

```shell
python -m pip install -r requirements.txt
python medallion.py
python -m unittest -v
```

El resultado se guarda en `.data/orders.duckdb`. Puedes pasar otra fuente del mismo esquema con `--source` y otro destino con `--output`. Para consultar el resultado:

```shell
python -c "import duckdb; db=duckdb.connect('.data/orders.duckdb', read_only=True); db.sql('SELECT * FROM gold.daily_sales ORDER BY order_date, channel').show()"
```

## Ejecutar el DAG

El DAG `medallion_orders` usa la API TaskFlow de Airflow. Ejecútalo en Linux, macOS o WSL con un entorno virtual de Python 3.12 activo:

```bash
export AIRFLOW_VERSION=3.1.8
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=false
export PYTHONPATH="$PWD"
python -m pip install "apache-airflow==$AIRFLOW_VERSION" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-$AIRFLOW_VERSION/constraints-3.12.txt"
python -m pip install -r requirements.txt
airflow db migrate
airflow dags test medallion_orders 2025-02-03T00:00:00+00:00
```

Las tareas son `ingest_bronze`, `build_silver`, `build_gold`, `validate_quality` y `publish_snapshot`. El DAG está programado diariamente en UTC, admite una ejecución activa y usa disco compartido entre las tareas. Las variables `MEDALLION_SOURCE` y `MEDALLION_OUTPUT` permiten elegir archivos distintos.

La publicación reemplaza el archivo de destino solo después de comprobar los conteos, la unicidad del grano, los importes por día y canal y el contrato de Gold. El límite de inválidos es 25 % del lote. Las revisiones reemplazadas se contabilizan por separado. Si la validación falla, la última instantánea publicada sigue disponible.

## Revisar cambios a las tablas

El SQL de transformación vive en `sql/` y el contrato de Gold en `contracts/daily_sales.json`. Cada cambio de esquema se revisa junto con su contrato y las pruebas del cálculo. GitHub Actions ejecuta las pruebas de DuckDB y una corrida del DAG en cada push y pull request.

**Contrato v2**. Se añadió `average_delivered_order_value_pen` como `DECIMAL(18,2)`. El cálculo toma solo pedidos entregados y devuelve `NULL` si el día y canal no tienen entregas. El cambio conserva las columnas anteriores y el grano por día y canal.

El ejemplo procesa una instantánea completa en cada ejecución. Es una demo reproducible de un nodo con datos sintéticos.
