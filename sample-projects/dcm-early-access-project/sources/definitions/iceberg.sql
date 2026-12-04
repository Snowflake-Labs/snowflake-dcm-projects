define schema DCM_DEMO_1{{env_suffix}}.LAKEHOUSE
	comment = 'Snowflake-managed Iceberg tables (Snowflake catalog and Snowflake storage)'
;


-- Iceberg table with Snowflake as catalog and Snowflake-managed storage (no external volume required)
define iceberg table DCM_DEMO_1{{env_suffix}}.LAKEHOUSE.DAILY_TRUCK_SALES (
	SALE_DATE date not null comment 'Calendar day of the aggregated sales',
	TRUCK_BRAND_NAME string,
	ORDER_COUNT number(38,0) default 0,
	REVENUE number(38,2)
)
	catalog = 'SNOWFLAKE'
	external_volume = 'SNOWFLAKE_MANAGED'
	comment = 'Snowflake-managed Iceberg table'
;

-- recomputes daily sales per truck from the RAW orders; called by the post hook call_iceberg_procedure.sql
define procedure DCM_DEMO_1{{env_suffix}}.LAKEHOUSE.SP_REFRESH_DAILY_TRUCK_SALES()
returns STRING
language SQL
as
begin
	merge into DCM_DEMO_1{{env_suffix}}.LAKEHOUSE.DAILY_TRUCK_SALES as TGT
	using (
		select
			to_date(OH.ORDER_TS) as SALE_DATE,
			T.TRUCK_BRAND_NAME,
			count(distinct OH.ORDER_ID) as ORDER_COUNT,
			sum(OD.QUANTITY * M.SALE_PRICE_USD) as REVENUE
		from
			DCM_DEMO_1{{env_suffix}}.RAW.ORDER_HEADER OH
		join
			DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL OD
			on OH.ORDER_ID = OD.ORDER_ID
		join
			DCM_DEMO_1{{env_suffix}}.RAW.MENU M
			on OD.MENU_ITEM_ID = M.MENU_ITEM_ID
		join
			DCM_DEMO_1{{env_suffix}}.RAW.TRUCK T
			on OH.TRUCK_ID = T.TRUCK_ID
		group by
			SALE_DATE,
			T.TRUCK_BRAND_NAME
	) as SRC
		on TGT.SALE_DATE = SRC.SALE_DATE
		and TGT.TRUCK_BRAND_NAME = SRC.TRUCK_BRAND_NAME
	when matched then
		update set
			TGT.ORDER_COUNT = SRC.ORDER_COUNT,
			TGT.REVENUE = SRC.REVENUE
	when not matched then
		insert (SALE_DATE, TRUCK_BRAND_NAME, ORDER_COUNT, REVENUE)
		values (SRC.SALE_DATE, SRC.TRUCK_BRAND_NAME, SRC.ORDER_COUNT, SRC.REVENUE);
	return 'DAILY_TRUCK_SALES refreshed';
end;

