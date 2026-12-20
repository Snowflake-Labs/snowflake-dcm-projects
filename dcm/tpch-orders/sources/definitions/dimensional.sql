DEFINE DYNAMIC TABLE {{ database }}.{{ core_schema }}.DIM_CUSTOMER
    TARGET_LAG = DOWNSTREAM
    WAREHOUSE = {{ refresh_warehouse }}
    REFRESH_MODE = INCREMENTAL
    INITIALIZE = ON_CREATE
    COMMENT = 'Current customer dimension with one row per customer ID'
AS
SELECT CUSTOMER_ID, CUSTOMER_NAME, MARKET_SEGMENT
FROM {{ database }}.{{ staging_schema }}.STG_CUSTOMERS;

DEFINE DYNAMIC TABLE {{ database }}.{{ core_schema }}.FCT_ORDERS
    TARGET_LAG = DOWNSTREAM
    WAREHOUSE = {{ refresh_warehouse }}
    REFRESH_MODE = INCREMENTAL
    INITIALIZE = ON_CREATE
    COMMENT = 'Order transaction fact with one row per order ID and its source order total'
AS
SELECT ORDER_ID, CUSTOMER_ID, ORDER_DATE, ORDER_STATUS, ORDER_TOTAL
FROM {{ database }}.{{ staging_schema }}.STG_ORDERS;
