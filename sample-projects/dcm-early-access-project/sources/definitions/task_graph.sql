define task graph DCM_DEMO_1{{env_suffix}}.RAW.MY_PIPELINE
    SCHEDULE = 'USING CRON 0 * * * * UTC'
    ROOTS = (
        DCM_DEMO_1{{env_suffix}}.RAW.INSERT_SAMPLE_DATA
    )
    TASK_DEFAULTS (
        WAREHOUSE = 'DCM_DEMO_1_WH{{env_suffix}}',
        COMMENT = 'Hourly ETL pipeline',
        LOG_LEVEL = 'INFO'
    )
    SUSPENDED
;


define task DCM_DEMO_1{{env_suffix}}.RAW.INGEST_DAILY_ORDERS
after 
    DCM_DEMO_1{{env_suffix}}.RAW.INSERT_SAMPLE_DATA
when 
    SYSTEM$STREAM_HAS_DATA('DCM_DEMO_1{{env_suffix}}.RAW.NEW_ORDERS_STREAM')
as
begin
    copy into 
        DCM_DEMO_1{{env_suffix}}.RAW.DAILY_ORDERS_INCOMING
    from 
        @DCM_DEMO_1{{env_suffix}}.RAW.TASTY_BYTES_ORDERS_STAGE
    file_format = 'DCM_DEMO_1{{env_suffix}}.RAW.DCM_DEMO_CSV'
    ON_ERROR = 'CONTINUE';


    call DCM_DEMO_1{{env_suffix}}.RAW.SP_UPSERT_FROM_INCOMING(
        'DCM_DEMO_1{{env_suffix}}.RAW.ORDER_HEADER',
        'ORDER_ID, CUSTOMER_ID, TRUCK_ID, ORDER_TS',
        'ORDER_ID'
    );

    call DCM_DEMO_1{{env_suffix}}.RAW.SP_UPSERT_FROM_INCOMING(
        'DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL',
        'ORDER_ID, MENU_ITEM_ID, QUANTITY'
    );

    truncate table DCM_DEMO_1{{env_suffix}}.RAW.DAILY_ORDERS_INCOMING;
    
    remove @DCM_DEMO_1{{env_suffix}}.RAW.TASTY_BYTES_ORDERS_STAGE pattern='.*.csv';
end;



-- simulates new orders on every run; dimension data is seeded by the post hook insert_seed_data.sql
define task DCM_DEMO_1{{env_suffix}}.RAW.INSERT_SAMPLE_DATA
as
begin
    let order_id_offset NUMBER := (
        select coalesce(max(ORDER_ID), 1000)
        from DCM_DEMO_1{{env_suffix}}.RAW.ORDER_HEADER
    );

    insert into DCM_DEMO_1{{env_suffix}}.RAW.ORDER_HEADER (ORDER_ID, CUSTOMER_ID, TRUCK_ID, ORDER_TS)
    select :order_id_offset + ROW_NUM, CUSTOMER_ID, TRUCK_ID, current_timestamp()
    from (values
        (1, 4, 103),  (2, 5, 104),  (3, 6, 105),  (4, 7, 106),
        (5, 8, 107),  (6, 9, 108),  (7, 10, 109), (8, 11, 110),
        (9, 12, 101), (10, 13, 102),(11, 14, 103),(12, 15, 104),
        (13, 16, 105),(14, 17, 106),(15, 18, 107),(16, 19, 108),
        (17, 20, 109),(18, 1, 110), (19, 2, 103), (20, 3, 104)
    ) as src(ROW_NUM, CUSTOMER_ID, TRUCK_ID);

    insert into DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL (ORDER_ID, MENU_ITEM_ID, QUANTITY)
    select :order_id_offset + ROW_NUM, MENU_ITEM_ID, QUANTITY
    from (values
        (1, 7, 3),  (1, 15, 2),
        (2, 8, 1),  (2, 16, 1),
        (3, 9, 1),  (3, 18, 1),
        (4, 10, 2), (4, 19, 2),
        (5, 11, 1), (5, 18, 1),
        (6, 12, 2), (6, 3, 1),
        (7, 13, 3), (7, 5, 3),
        (8, 14, 2), (8, 15, 2),
        (9, 1, 1),  (9, 6, 1),
        (10, 2, 2), (10, 3, 2),
        (11, 7, 2), (11, 16, 1),
        (12, 8, 1), (12, 15, 1),
        (13, 9, 2), (13, 19, 1),
        (14, 10, 1), (14, 18, 2),
        (15, 11, 2), (15, 5, 1),
        (16, 12, 1), (16, 3, 1),
        (17, 13, 2), (17, 15, 2),
        (18, 14, 3), (18, 19, 1),
        (19, 17, 1), (19, 20, 1),
        (20, 6, 2), (20, 16, 1)
    ) as src(ROW_NUM, MENU_ITEM_ID, QUANTITY);

end;
