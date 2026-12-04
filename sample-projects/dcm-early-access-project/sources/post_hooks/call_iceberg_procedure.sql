-- ### Derived Iceberg table, recomputed from the RAW orders

call DCM_DEMO_1{{env_suffix}}.LAKEHOUSE.SP_REFRESH_DAILY_TRUCK_SALES();