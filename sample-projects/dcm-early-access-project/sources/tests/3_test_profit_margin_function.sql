-- Unit test for DCM_DEMO_1{{env_suffix}}.ANALYTICS.CALCULATE_PROFIT_MARGIN with known
-- inputs, including the zero-revenue guard, a loss, and rounding to two decimals
declare
	V_CASE_COUNT NUMBER;
	V_MISMATCH_COUNT NUMBER;
	PROFIT_MARGIN_MISMATCH exception (-20006, 'CALCULATE_PROFIT_MARGIN returned an unexpected value for at least one test case');

BEGIN BRANCH

	select
		count(*),
		count_if(
			DCM_DEMO_1{{env_suffix}}.ANALYTICS.CALCULATE_PROFIT_MARGIN(REVENUE, COST) is distinct from EXPECTED_MARGIN
		)
	into
		:V_CASE_COUNT,
		:V_MISMATCH_COUNT
	from
		(
			select
				COLUMN1 as REVENUE,
				COLUMN2 as COST,
				COLUMN3::NUMBER(10,2) as EXPECTED_MARGIN
			from
				values
					(200, 150, 25.00),
					(100, 100, 0.00),
					(100, 120, -20.00),
					(3, 1, 66.67),
					(0, 0, 0.00),
					(0, 50, 0.00)
		)
	;

	if (V_MISMATCH_COUNT <> 0) then
		raise PROFIT_MARGIN_MISMATCH;
	end if;

END BRANCH;