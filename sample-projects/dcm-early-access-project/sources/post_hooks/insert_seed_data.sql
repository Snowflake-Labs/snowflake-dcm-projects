-- ### Seed dimension and dictionary data plus a starting set of orders
-- Every merge only inserts rows whose key does not exist yet, so this hook runs safely with every deployment.
-- New orders after the initial set are simulated by the task graph DCM_DEMO_1{{env_suffix}}.RAW.MY_PIPELINE.


merge into DCM_DEMO_1{{env_suffix}}.RAW.TRUCK as TGT
using (
	select
		COLUMN1 as TRUCK_ID,
		COLUMN2 as TRUCK_BRAND_NAME,
		COLUMN3 as MENU_TYPE
	from
		values
			(101, 'Falafel Factory', 'Middle Eastern'),
			(102, 'Grill Seekers', 'Burgers & Fries'),
			(103, 'Taco Titan', 'Mexican Street Food'),
			(104, 'The Rolling Dough', 'Artisan Pizza'),
			(105, 'Wok n Roll', 'Asian Fusion'),
			(106, 'Curry in a Hurry', 'Indian Express'),
			(107, 'Seoul Food', 'Korean BBQ'),
			(108, 'The Pita Pit Stop', 'Mediterranean'),
			(109, 'BBQ Barn', 'Slow-cooked Brisket'),
			(110, 'Sweet Retreat', 'Desserts & Shakes')
) as SRC
	on TGT.TRUCK_ID = SRC.TRUCK_ID
when not matched then
	insert (TRUCK_ID, TRUCK_BRAND_NAME, MENU_TYPE)
	values (SRC.TRUCK_ID, SRC.TRUCK_BRAND_NAME, SRC.MENU_TYPE)
;


-- adding delay to see progress bar
select system$wait(2);


merge into DCM_DEMO_1{{env_suffix}}.RAW.MENU as TGT
using (
	select
		COLUMN1 as MENU_ITEM_ID,
		COLUMN2 as MENU_ITEM_NAME,
		COLUMN3 as ITEM_CATEGORY,
		COLUMN4 as COST_OF_GOODS_USD,
		COLUMN5 as SALE_PRICE_USD
	from
		values
			(1, 'Falafel Wrap', 'Wraps', 2.50, 9.00),
			(2, 'Classic Cheeseburger', 'Burgers', 3.50, 11.00),
			(3, 'Truffle Fries', 'Sides', 1.50, 6.50),
			(4, 'Vanilla Milkshake', 'Drinks', 1.25, 5.50),
			(5, 'Cold Brew Coffee', 'Drinks', 0.80, 4.00),
			(6, 'Chicken Gyro', 'Wraps', 3.25, 10.50),
			(7, 'Beef Birria Tacos', 'Tacos', 3.00, 11.50),
			(8, 'Margherita Pizza', 'Pizza', 4.50, 12.00),
			(9, 'Pad Thai', 'Noodles', 3.50, 10.00),
			(10, 'Chicken Tikka Masala', 'Curry', 4.00, 13.50),
			(11, 'Bulgogi Bowl', 'Bowls', 4.25, 12.50),
			(12, 'Lamb Gyro', 'Wraps', 4.00, 10.00),
			(13, 'Pulled Pork Slider', 'Burgers', 2.50, 8.00),
			(14, 'Chocolate Lava Cake', 'Desserts', 1.50, 6.00),
			(15, 'Iced Matcha Latte', 'Drinks', 1.20, 5.00),
			(16, 'Garlic Parmesan Wings', 'Sides', 3.00, 9.00),
			(17, 'Vegan Poke Bowl', 'Bowls', 4.00, 13.00),
			(18, 'Kimchi Fries', 'Sides', 2.50, 7.50),
			(19, 'Mango Lassi', 'Drinks', 1.00, 4.50),
			(20, 'Double Pepperoni Pizza', 'Pizza', 5.00, 14.00)
) as SRC
	on TGT.MENU_ITEM_ID = SRC.MENU_ITEM_ID
when not matched then
	insert (MENU_ITEM_ID, MENU_ITEM_NAME, ITEM_CATEGORY, COST_OF_GOODS_USD, SALE_PRICE_USD)
	values (SRC.MENU_ITEM_ID, SRC.MENU_ITEM_NAME, SRC.ITEM_CATEGORY, SRC.COST_OF_GOODS_USD, SRC.SALE_PRICE_USD)
;


-- item dictionary derived from the menu
merge into DCM_DEMO_1{{env_suffix}}.RAW.ALL_ITEMS as TGT
using (
	select
		MENU_ITEM_NAME as ITEM_NAME,
		to_varchar(MENU_ITEM_ID) as ITEM_ID,
		array_construct(ITEM_CATEGORY) as ITEM_CATEGORY
	from
		DCM_DEMO_1{{env_suffix}}.RAW.MENU
) as SRC
	on TGT.ITEM_ID = SRC.ITEM_ID
when not matched then
	insert (ITEM_NAME, ITEM_ID, ITEM_CATEGORY)
	values (SRC.ITEM_NAME, SRC.ITEM_ID, SRC.ITEM_CATEGORY)
;


-- one region per truck location; REGION_ID matches INVENTORY.REGION_ID
merge into DCM_DEMO_1{{env_suffix}}.RAW.ALL_REGIONS as TGT
using (
	select
		COLUMN1 as REGION_ID,
		COLUMN2 as REGION,
		COLUMN3 as COUNTRY,
		split(COLUMN4, '|') as CATEGORIES,
		COLUMN5 as ONLINE
	from
		values
			(101, 'Manhattan', 'United States', 'Wraps|Drinks', true),
			(102, 'Brooklyn', 'United States', 'Burgers|Sides|Drinks', true),
			(103, 'Westminster', 'United Kingdom', 'Tacos|Drinks', false),
			(104, 'Shoreditch', 'United Kingdom', 'Pizza|Sides', true),
			(105, 'The Loop', 'United States', 'Noodles|Sides', false),
			(106, 'Wicker Park', 'United States', 'Curry|Drinks', true),
			(107, 'Mission District', 'United States', 'Bowls|Sides', true),
			(108, 'SoMa', 'United States', 'Wraps|Bowls', false),
			(109, 'South Congress', 'United States', 'Burgers|Drinks', true),
			(110, 'East Austin', 'United States', 'Desserts|Drinks', false)
) as SRC
	on TGT.REGION_ID = SRC.REGION_ID
when not matched then
	insert (REGION, REGION_ID, COUNTRY, CATEGORIES, ONLINE)
	values (SRC.REGION, SRC.REGION_ID, SRC.COUNTRY, SRC.CATEGORIES, SRC.ONLINE)
;


select system$wait(2);


merge into DCM_DEMO_1{{env_suffix}}.RAW.CUSTOMER as TGT
using (
	select
		COLUMN1 as CUSTOMER_ID,
		COLUMN2 as FIRST_NAME,
		COLUMN3 as LAST_NAME,
		COLUMN4 as CITY
	from
		values
			(1, 'Alice', 'Johnson', 'New York'),
			(2, 'Bob', 'Smith', 'London'),
			(3, 'Carol', 'Williams', 'Chicago'),
			(4, 'David', 'Miller', 'London'),
			(5, 'Eve', 'Davis', 'New York'),
			(6, 'Frank', 'Wilson', 'Chicago'),
			(7, 'Grace', 'Lee', 'San Francisco'),
			(8, 'Hank', 'Moore', 'Austin'),
			(9, 'Ivy', 'Taylor', 'London'),
			(10, 'Jack', 'Anderson', 'New York'),
			(11, 'Karen', 'Thomas', 'Chicago'),
			(12, 'Leo', 'White', 'Austin'),
			(13, 'Mia', 'Harris', 'San Francisco'),
			(14, 'Noah', 'Martin', 'London'),
			(15, 'Olivia', 'Thompson', 'New York'),
			(16, 'Paul', 'Garcia', 'Austin'),
			(17, 'Quinn', 'Martinez', 'Chicago'),
			(18, 'Rose', 'Robinson', 'London'),
			(19, 'Sam', 'Clark', 'San Francisco'),
			(20, 'Tina', 'Rodriguez', 'New York')
) as SRC
	on TGT.CUSTOMER_ID = SRC.CUSTOMER_ID
when not matched then
	insert (CUSTOMER_ID, FIRST_NAME, LAST_NAME, CITY)
	values (SRC.CUSTOMER_ID, SRC.FIRST_NAME, SRC.LAST_NAME, SRC.CITY)
;


merge into DCM_DEMO_1{{env_suffix}}.RAW.INVENTORY as TGT
using (
	select
		COLUMN1 as ITEM_ID,
		COLUMN2 as REGION_ID,
		COLUMN3 as IN_STOCK,
		COLUMN4::date as COUNTED_ON
	from
		values
			(1, 101, 60, '2023-10-27'), (6, 101, 45, '2023-10-27'),
			(2, 102, 70, '2023-10-27'), (3, 102, 80, '2023-10-27'),
			(4, 102, 35, '2023-10-27'), (5, 102, 90, '2023-10-27'),
			(7, 103, 50, '2023-10-27'), (8, 104, 40, '2023-10-27'),
			(9, 105, 30, '2023-10-27'), (10, 106, 45, '2023-10-27'),
			(11, 107, 35, '2023-10-27'), (12, 108, 60, '2023-10-27'),
			(13, 109, 55, '2023-10-27'), (14, 110, 25, '2023-10-27'),
			(7, 103, 42, '2023-10-28'), (8, 104, 35, '2023-10-28'),
			(9, 105, 22, '2023-10-28'), (10, 106, 38, '2023-10-28'),
			(11, 107, 28, '2023-10-28'), (12, 108, 45, '2023-10-28'),
			(15, 103, 100, '2023-10-27'), (16, 104, 80, '2023-10-27'),
			(17, 105, 40, '2023-10-27'), (18, 107, 90, '2023-10-27'),
			(19, 106, 60, '2023-10-27'), (20, 104, 30, '2023-10-27')
) as SRC
	on TGT.ITEM_ID = SRC.ITEM_ID
	and TGT.REGION_ID = SRC.REGION_ID
	and TGT.COUNTED_ON = SRC.COUNTED_ON
when not matched then
	insert (ITEM_ID, REGION_ID, IN_STOCK, COUNTED_ON)
	values (SRC.ITEM_ID, SRC.REGION_ID, SRC.IN_STOCK, SRC.COUNTED_ON)
;


-- ### Team dictionaries rendered from the templating teams list

{% for team in teams %}
	{% set team_name = team.name | upper %}
	merge into DCM_DEMO_1{{env_suffix}}.{{team_name}}.PRODUCTS as TGT
	using (
		select
			ITEM_NAME,
			ITEM_ID,
			ITEM_CATEGORY
		from
			DCM_DEMO_1{{env_suffix}}.RAW.ALL_ITEMS
	) as SRC
		on TGT.ITEM_ID = SRC.ITEM_ID
	when not matched then
		insert (ITEM_NAME, ITEM_ID, ITEM_CATEGORY)
		values (SRC.ITEM_NAME, SRC.ITEM_ID, SRC.ITEM_CATEGORY)
	;

	{% if team_name == 'HR' %}
		merge into DCM_DEMO_1{{env_suffix}}.{{team_name}}.EMPLOYEES as TGT
		using (
			select
				COLUMN1 as ID,
				COLUMN2 as NAME
			from
				values
					(1, 'Alex Morgan'),
					(2, 'Jordan Lee'),
					(3, 'Taylor Kim'),
					(4, 'Casey Brooks')
		) as SRC
			on TGT.ID = SRC.ID
		when not matched then
			insert (ID, NAME)
			values (SRC.ID, SRC.NAME)
		;
	{% endif %}
{% endfor %}


-- ### Starting set of orders (the task graph appends new orders with higher ORDER_IDs)

merge into DCM_DEMO_1{{env_suffix}}.RAW.ORDER_HEADER as TGT
using (
	select
		COLUMN1 as ORDER_ID,
		COLUMN2 as CUSTOMER_ID,
		COLUMN3 as TRUCK_ID,
		COLUMN4::timestamp_ntz as ORDER_TS
	from
		values
			(1001, 1, 101, '2023-10-27 11:00:00'), (1002, 2, 102, '2023-10-27 11:30:00'),
			(1003, 3, 101, '2023-10-27 12:15:00'), (1004, 1, 102, '2023-10-28 12:00:00'),
			(1005, 2, 101, '2023-10-28 13:00:00'),
			(1006, 4, 103, '2023-10-28 14:00:00'), (1007, 5, 104, '2023-10-28 14:15:00'),
			(1008, 6, 105, '2023-10-28 15:30:00'), (1009, 7, 106, '2023-10-28 16:45:00'),
			(1010, 8, 107, '2023-10-28 17:00:00'), (1011, 9, 108, '2023-10-29 11:30:00'),
			(1012, 10, 109, '2023-10-29 12:00:00'), (1013, 11, 110, '2023-10-29 12:15:00'),
			(1014, 12, 101, '2023-10-29 13:00:00'), (1015, 13, 102, '2023-10-29 13:30:00'),
			(1016, 14, 103, '2023-10-29 14:00:00'), (1017, 15, 104, '2023-10-29 14:20:00'),
			(1018, 16, 105, '2023-10-29 15:00:00'), (1019, 17, 106, '2023-10-29 15:45:00'),
			(1020, 18, 107, '2023-10-29 16:10:00'), (1021, 19, 108, '2023-10-29 17:00:00'),
			(1022, 20, 109, '2023-10-30 11:00:00'), (1023, 1, 110, '2023-10-30 11:30:00'),
			(1024, 2, 103, '2023-10-30 12:15:00'), (1025, 3, 104, '2023-10-30 13:00:00')
) as SRC
	on TGT.ORDER_ID = SRC.ORDER_ID
when not matched then
	insert (ORDER_ID, CUSTOMER_ID, TRUCK_ID, ORDER_TS)
	values (SRC.ORDER_ID, SRC.CUSTOMER_ID, SRC.TRUCK_ID, SRC.ORDER_TS)
;


merge into DCM_DEMO_1{{env_suffix}}.RAW.ORDER_DETAIL as TGT
using (
	select
		COLUMN1 as ORDER_ID,
		COLUMN2 as MENU_ITEM_ID,
		COLUMN3 as QUANTITY
	from
		values
			(1001, 1, 2), (1001, 4, 1),   -- Falafel Wrap & Milkshake
			(1002, 2, 1), (1002, 3, 1),   -- Cheeseburger & Truffle Fries
			(1003, 6, 1), (1003, 5, 2),   -- Chicken Gyro & Coffee
			(1004, 2, 2), (1004, 3, 2),   -- Cheeseburgers & Truffle Fries
			(1005, 1, 1), (1005, 6, 1),   -- Falafel Wrap & Chicken Gyro
			(1006, 7, 3), (1006, 15, 2),  -- Tacos & Matcha
			(1007, 8, 1), (1007, 16, 1),  -- Pizza & Wings
			(1008, 9, 1), (1008, 18, 1),  -- Pad Thai & Kimchi Fries
			(1009, 10, 2), (1009, 19, 2), -- Curry & Lassi
			(1010, 11, 1), (1010, 18, 1), -- Bulgogi & Fries
			(1011, 12, 2), (1011, 3, 1),  -- Gyro & Truffle Fries
			(1012, 13, 3), (1012, 5, 3),  -- Sliders & Coffee
			(1013, 14, 2), (1013, 15, 2), -- Lava Cake & Matcha
			(1014, 1, 1), (1014, 6, 1),   -- Falafel & Chicken Gyro
			(1015, 2, 2), (1015, 3, 2),   -- Burgers & Fries
			(1016, 7, 2), (1016, 19, 1),  -- Tacos & Lassi
			(1017, 20, 1), (1017, 16, 1), -- Pepperoni Pizza & Wings
			(1018, 9, 2),                 -- Pad Thai
			(1019, 10, 1), (1019, 19, 1), -- Curry & Lassi
			(1020, 11, 2), (1020, 18, 1), -- Bulgogi & Kimchi Fries
			(1021, 12, 1), (1021, 17, 1), -- Lamb Gyro & Poke Bowl
			(1022, 13, 2), (1022, 4, 1),  -- Sliders & Milkshake
			(1023, 14, 1), (1023, 15, 1), -- Lava Cake & Matcha
			(1024, 7, 4),                 -- Tacos
			(1025, 8, 2), (1025, 16, 1)   -- Pizza & Wings
) as SRC
	on TGT.ORDER_ID = SRC.ORDER_ID
	and TGT.MENU_ITEM_ID = SRC.MENU_ITEM_ID
when not matched then
	insert (ORDER_ID, MENU_ITEM_ID, QUANTITY)
	values (SRC.ORDER_ID, SRC.MENU_ITEM_ID, SRC.QUANTITY)
;