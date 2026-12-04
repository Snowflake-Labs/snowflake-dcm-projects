-- Calls DCM_DEMO_1{{env_suffix}}.RAW.SP_UPSERT_FROM_INCOMING on a small fixture, fails if
-- the call takes longer than V_MAX_RUNTIME_MS, and validates the deduplication result
declare
	V_MAX_RUNTIME_MS NUMBER default 30000;
	V_START_TS TIMESTAMP_LTZ;
	V_END_TS TIMESTAMP_LTZ;
	V_RUNTIME_MS NUMBER;
	V_ROW_COUNT NUMBER;
	V_MATCH_COUNT NUMBER;
	RUNTIME_EXCEEDED exception (-20003, 'SP_UPSERT_FROM_INCOMING exceeded the maximum runtime');
	ROW_COUNT_MISMATCH exception (-20004, 'ORDER_DETAIL must contain the existing row plus one deduplicated new order');
	FIXTURE_VALUE_MISMATCH exception (-20005, 'ORDER_DETAIL must keep the existing order unchanged and insert the new order once');

BEGIN BRANCH

	truncate table DCM_DEMO_1{{env_suffix}}.RAW.DAILY_ORDERS_INCOMING;
	truncate table DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL;

	-- Order 2 already exists in the target and must not be inserted again
	insert into DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL (
		ORDER_ID,
		MENU_ITEM_ID,
		QUANTITY
	)
	values
		(2, 11, 1)
	;

	-- Order 1 arrives twice (duplicate file row), order 2 arrives again with a different quantity
	insert into DCM_DEMO_1{{env_suffix}}.RAW.DAILY_ORDERS_INCOMING (
		ORDER_ID,
		CUSTOMER_ID,
		TRUCK_ID,
		ORDER_TS,
		MENU_ITEM_ID,
		QUANTITY
	)
	select
		COLUMN1,
		COLUMN2,
		COLUMN3,
		COLUMN4::TIMESTAMP_NTZ,
		COLUMN5,
		COLUMN6
	from
		values
			(1, 100, 7, '2026-11-01 12:00:00', 10, 2),
			(1, 100, 7, '2026-11-01 12:00:00', 10, 2),
			(2, 101, 3, '2026-11-01 12:05:00', 11, 5)
	;

	V_START_TS := current_timestamp();

	call DCM_DEMO_1{{env_suffix}}.RAW.SP_UPSERT_FROM_INCOMING(
		'DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL',
		'ORDER_ID, MENU_ITEM_ID, QUANTITY',
		'ORDER_ID'
	);

	V_END_TS := current_timestamp();
	V_RUNTIME_MS := timestampdiff(millisecond, :V_START_TS, :V_END_TS);

	if (V_RUNTIME_MS > V_MAX_RUNTIME_MS) then
		raise RUNTIME_EXCEEDED;
	end if;

	select
		count(*),
		count_if(
			(ORDER_ID = 1 and MENU_ITEM_ID = 10 and QUANTITY = 2)
			or (ORDER_ID = 2 and MENU_ITEM_ID = 11 and QUANTITY = 1)
		)
	into
		:V_ROW_COUNT,
		:V_MATCH_COUNT
	from
		DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL
	;

	if (V_ROW_COUNT <> 2) then
		raise ROW_COUNT_MISMATCH;
	end if;

	if (V_MATCH_COUNT <> 2) then
		raise FIXTURE_VALUE_MISMATCH;
	end if;

END BRANCH;