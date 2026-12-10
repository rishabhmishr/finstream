-- FinStream PostgreSQL star schema
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_id VARCHAR(32) PRIMARY KEY,
    customer_name VARCHAR(200) NOT NULL,
    email VARCHAR(320),
    risk_score INTEGER CHECK (risk_score BETWEEN 0 AND 100),
    loyalty_tier VARCHAR(20),
    country VARCHAR(8),
    customer_since DATE
);

CREATE TABLE IF NOT EXISTS dim_merchant (
    merchant_id VARCHAR(32) PRIMARY KEY,
    merchant_name VARCHAR(200) NOT NULL,
    merchant_category VARCHAR(100),
    country VARCHAR(8)
);

CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id VARCHAR(32) NOT NULL,
    customer_id VARCHAR(32) REFERENCES dim_customer(customer_id),
    merchant_id VARCHAR(32) REFERENCES dim_merchant(merchant_id),
    transaction_ts TIMESTAMP NOT NULL,
    transaction_date DATE NOT NULL,
    amount NUMERIC(18,2) NOT NULL,
    currency VARCHAR(8),
    channel VARCHAR(20),
    status VARCHAR(20),
    country VARCHAR(8),
    merchant_name VARCHAR(200),
    merchant_category VARCHAR(100),
    PRIMARY KEY (transaction_id, transaction_date)
);

CREATE INDEX IF NOT EXISTS idx_fact_customer_ts
    ON fact_transactions (customer_id, transaction_ts);
CREATE INDEX IF NOT EXISTS idx_fact_merchant_date
    ON fact_transactions (merchant_id, transaction_date);

CREATE OR REPLACE VIEW vw_daily_gmv AS
SELECT
    transaction_date,
    currency,
    COUNT(*) AS transaction_count,
    SUM(amount) FILTER (WHERE status = 'POSTED') AS posted_gmv,
    ROUND(AVG(amount), 2) AS average_transaction
FROM fact_transactions
GROUP BY transaction_date, currency;

CREATE OR REPLACE VIEW vw_customer_7d_spend AS
WITH daily_customer_spend AS (
    SELECT customer_id, transaction_date,
           SUM(amount) FILTER (WHERE status = 'POSTED') AS daily_spend
    FROM fact_transactions
    WHERE customer_id IS NOT NULL
    GROUP BY customer_id, transaction_date
)
SELECT customer_id, transaction_date,
       daily_spend,
       SUM(daily_spend) OVER (
           PARTITION BY customer_id
           ORDER BY transaction_date
           RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW
       ) AS rolling_7d_spend,
       AVG(daily_spend) OVER (
           PARTITION BY customer_id
           ORDER BY transaction_date
           ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
       ) AS rolling_7d_average
FROM daily_customer_spend;

CREATE OR REPLACE VIEW vw_high_spend_anomalies AS
WITH merchant_stats AS (
    SELECT merchant_id,
           AVG(amount) AS avg_amount,
           STDDEV_SAMP(amount) AS stddev_amount
    FROM fact_transactions
    WHERE status = 'POSTED'
    GROUP BY merchant_id
)
SELECT f.transaction_id, f.customer_id, f.merchant_id,
       f.transaction_ts, f.amount, f.merchant_category,
       ROUND((f.amount - s.avg_amount) / NULLIF(s.stddev_amount, 0), 2) AS z_score
FROM fact_transactions f
JOIN merchant_stats s ON s.merchant_id = f.merchant_id
WHERE s.stddev_amount > 0
  AND ABS((f.amount - s.avg_amount) / s.stddev_amount) >= 3
  AND f.status = 'POSTED';

-- Post-load reconciliation; rerun after each load.
SELECT
    (SELECT COUNT(*) FROM dim_customer) AS dim_customer_rows,
    (SELECT COUNT(*) FROM dim_merchant) AS dim_merchant_rows,
    (SELECT COUNT(*) FROM fact_transactions) AS fact_transaction_rows,
    (SELECT COALESCE(SUM(amount), 0) FROM fact_transactions) AS fact_amount_total,
    COUNT(*) FILTER (WHERE customer_id IS NULL) AS facts_without_customer,
    COUNT(*) FILTER (WHERE merchant_id IS NULL) AS facts_without_merchant
FROM fact_transactions;
