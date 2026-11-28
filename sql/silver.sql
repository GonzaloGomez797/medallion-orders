CREATE OR REPLACE TABLE silver.assessed_orders AS
WITH parsed AS (
    SELECT
        raw.source_row,
        TRY_CAST(raw.order_id AS BIGINT) AS order_id,
        TRY_CAST(raw.ordered_on AS DATE) AS ordered_on,
        TRY_CAST(raw.updated_at AS TIMESTAMP) AS updated_at,
        LOWER(TRIM(raw.channel)) AS channel,
        LOWER(TRIM(raw.status)) AS status,
        TRY_CAST(raw.amount_pen AS DECIMAL(18, 2)) AS amount_pen
    FROM bronze.orders_raw AS raw
),
validated AS (
    SELECT *,
        CASE
            WHEN order_id IS NULL OR order_id <= 0 THEN 'invalid_order_id'
            WHEN ordered_on IS NULL OR updated_at IS NULL OR CAST(updated_at AS DATE) < ordered_on
                THEN 'invalid_order_dates'
            WHEN channel IS NULL OR channel NOT IN ('web', 'store') THEN 'invalid_channel'
            WHEN status IS NULL OR status NOT IN ('pending', 'delivered', 'cancelled')
                THEN 'invalid_status'
            WHEN amount_pen IS NULL OR amount_pen <= 0 THEN 'invalid_amount'
        END AS invalid_reason
    FROM parsed
),
ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY (invalid_reason IS NOT NULL), updated_at DESC NULLS LAST, source_row DESC
    ) AS revision
    FROM validated
)
SELECT * EXCLUDE (invalid_reason, revision),
    COALESCE(invalid_reason, CASE WHEN revision > 1 THEN 'superseded_order' END) AS reason
FROM ranked;

CREATE OR REPLACE TABLE silver.orders AS
SELECT * EXCLUDE (reason) FROM silver.assessed_orders WHERE reason IS NULL;

CREATE OR REPLACE TABLE silver.rejected_orders AS
SELECT raw.*, assessed.reason
FROM bronze.orders_raw AS raw
JOIN silver.assessed_orders AS assessed USING (source_row)
WHERE assessed.reason IS NOT NULL;
