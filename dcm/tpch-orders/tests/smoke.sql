-- Run after DCM deploy. The workflow supplies core_schema and mart_schema.
EXECUTE IMMEDIATE $$
DECLARE
    order_count NUMBER;
    invalid_count NUMBER;
    mart_difference_count NUMBER;
    invalid_fact EXCEPTION (-20001, 'Order fact is empty or contains invalid or duplicate orders');
    invalid_dimension EXCEPTION (-20002, 'Customer dimension contains null attributes or duplicate keys');
    missing_customer EXCEPTION (-20003, 'An order has no matching customer dimension row');
    invalid_mart EXCEPTION (-20004, 'Mart grain, counts or order values differ from the fact and dimension');
BEGIN
    SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT ORDER_ID)
        + COALESCE(COUNT_IF(CUSTOMER_ID IS NULL OR ORDER_DATE IS NULL OR ORDER_TOTAL IS NULL OR ORDER_TOTAL < 0), 0)
        INTO :order_count, :invalid_count
    FROM DCM_ORDERS.{{ core_schema }}.FCT_ORDERS;
    IF (order_count = 0 OR COALESCE(invalid_count, 0) > 0) THEN
        RAISE invalid_fact;
    END IF;

    SELECT COUNT(*) - COUNT(DISTINCT CUSTOMER_ID)
        + COALESCE(COUNT_IF(CUSTOMER_NAME IS NULL OR NULLIF(MARKET_SEGMENT, '') IS NULL), 0)
        INTO :invalid_count
    FROM DCM_ORDERS.{{ core_schema }}.DIM_CUSTOMER;
    IF (invalid_count > 0) THEN
        RAISE invalid_dimension;
    END IF;

    SELECT COUNT(*) INTO :invalid_count
    FROM DCM_ORDERS.{{ core_schema }}.FCT_ORDERS AS orders
    LEFT JOIN DCM_ORDERS.{{ core_schema }}.DIM_CUSTOMER AS customers
        ON orders.CUSTOMER_ID = customers.CUSTOMER_ID
    WHERE customers.CUSTOMER_ID IS NULL;
    IF (invalid_count > 0) THEN
        RAISE missing_customer;
    END IF;

    WITH expected AS (
        SELECT DATE_TRUNC('MONTH', orders.ORDER_DATE) AS ORDER_MONTH, customers.MARKET_SEGMENT,
            COUNT(*) AS ORDER_COUNT, SUM(orders.ORDER_TOTAL) AS TOTAL_ORDER_VALUE
        FROM DCM_ORDERS.{{ core_schema }}.FCT_ORDERS AS orders
        JOIN DCM_ORDERS.{{ core_schema }}.DIM_CUSTOMER AS customers
            ON orders.CUSTOMER_ID = customers.CUSTOMER_ID
        GROUP BY 1, 2
    ), actual AS (
        SELECT ORDER_MONTH, MARKET_SEGMENT, COUNT(*) AS ROWS_PER_KEY,
            MIN(ORDER_COUNT) AS ORDER_COUNT, MIN(TOTAL_ORDER_VALUE) AS TOTAL_ORDER_VALUE
        FROM DCM_ORDERS.{{ mart_schema }}.MART_MONTHLY_SEGMENT_ORDERS
        GROUP BY 1, 2
    )
    SELECT COUNT(*) INTO :mart_difference_count
    FROM actual
    FULL OUTER JOIN expected USING (ORDER_MONTH, MARKET_SEGMENT)
    WHERE actual.ROWS_PER_KEY IS DISTINCT FROM 1
       OR expected.ORDER_COUNT IS NULL
       OR actual.ORDER_COUNT IS DISTINCT FROM expected.ORDER_COUNT
       OR actual.TOTAL_ORDER_VALUE IS DISTINCT FROM expected.TOTAL_ORDER_VALUE;
    IF (mart_difference_count > 0) THEN
        RAISE invalid_mart;
    END IF;

    RETURN 'Orders mart smoke tests passed';
END;
$$;
