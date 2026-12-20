DEFINE DYNAMIC TABLE {{ database }}.{{ mart_schema }}.MART_MONTHLY_SEGMENT_ORDERS
    TARGET_LAG = '{{ mart_target_lag }}'
    WAREHOUSE = {{ refresh_warehouse }}
    REFRESH_MODE = INCREMENTAL
    INITIALIZE = ON_CREATE
    COMMENT = 'Monthly order count and total order value by customer market segment'
AS
SELECT
    CAST(DATE_TRUNC('MONTH', orders.ORDER_DATE) AS DATE) AS ORDER_MONTH,
    customers.MARKET_SEGMENT,
    COUNT(*) AS ORDER_COUNT,
    SUM(orders.ORDER_TOTAL) AS TOTAL_ORDER_VALUE
FROM {{ database }}.{{ core_schema }}.FCT_ORDERS AS orders
INNER JOIN {{ database }}.{{ core_schema }}.DIM_CUSTOMER AS customers
    ON orders.CUSTOMER_ID = customers.CUSTOMER_ID
GROUP BY 1, 2;
