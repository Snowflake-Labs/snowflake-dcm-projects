-- Replaces the customer data with three known rows and validates the downstream
-- view DCM_DEMO_1{{env_suffix}}.SERVE.V_CUSTOMER_DETAILS (row count and EMAIL derivation)
declare
	V_ROW_COUNT NUMBER;
	V_MATCH_COUNT NUMBER;
	ROW_COUNT_MISMATCH exception (-20001, 'V_CUSTOMER_DETAILS must return exactly the three fixture customers');
	FIXTURE_VALUE_MISMATCH exception (-20002, 'V_CUSTOMER_DETAILS must return the expected EMAIL for every fixture customer');

BEGIN BRANCH

	truncate table DCM_DEMO_1{{env_suffix}}.RAW.CUSTOMER;

	insert into DCM_DEMO_1{{env_suffix}}.RAW.CUSTOMER (
		CUSTOMER_ID,
		FIRST_NAME,
		LAST_NAME,
		CITY
	)
	select
		COLUMN1,
		COLUMN2,
		COLUMN3,
		COLUMN4
	from
		values
			(1, 'Ada', 'Lovelace', 'London'),
			(42, 'Grace', 'Hopper', 'New York City'),
			(1001, 'Alan', 'Turing', 'Manchester')
	;

	select
		count(*),
		count_if(
			(CUSTOMER_ID = 1 and EMAIL = 'customer.1@example.com' and CITY = 'London')
			or (CUSTOMER_ID = 42 and EMAIL = 'customer.42@example.com' and CITY = 'New York City')
			or (CUSTOMER_ID = 1001 and EMAIL = 'customer.1001@example.com' and CITY = 'Manchester')
		)
	into
		:V_ROW_COUNT,
		:V_MATCH_COUNT
	from
		DCM_DEMO_1{{env_suffix}}.SERVE.V_CUSTOMER_DETAILS
	;

	if (V_ROW_COUNT <> 3) then
		raise ROW_COUNT_MISMATCH;
	end if;

	if (V_MATCH_COUNT <> 3) then
		raise FIXTURE_VALUE_MISMATCH;
	end if;

END BRANCH;