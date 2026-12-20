# TPC-H orders with Snowflake DCM

This demo uses Snowflake Database Change Management to deploy the SQL definitions and dynamic tables to refresh the data. It starts with January 1995 orders from `SNOWFLAKE_SAMPLE_DATA.TPCH_SF1` and the corresponding customers. Bootstrap copies this slice into native tables with change tracking, so Snowflake controls change tracking and refreshes locally.

| Model | Grain | Purpose |
| --- | --- | --- |
| `STG_ORDERS` | One row per source order | Rename source columns and type the dates and order amounts |
| `STG_CUSTOMERS` | One row per source customer | Clean the customer name and market segment |
| `FCT_ORDERS` | One row per order | Keep the order amount and the customer ID used to join the dimension |
| `DIM_CUSTOMER` | One row per customer | Expose current customer attributes with Type 1 behavior |
| `MART_MONTHLY_SEGMENT_ORDERS` | One row per order month and market segment | Report the number and total value of orders |

The order value uses TPC-H's order total. It is the amount recorded on the order. If a customer's market segment changes, a refresh attributes their orders to the current segment.

Snowflake derives the dependency graph from the SQL references. The staging tables, fact, and dimension have `TARGET_LAG = DOWNSTREAM`. The mart has a one-hour target lag, which drives the upstream refreshes. Target lag is a freshness objective relative to the sources. The demo sample is static after bootstrap, so the rows only change when the local sources or model definitions change.

## One-time setup

1. Run [bootstrap/snowflake.sql](dcm/tpch-orders/bootstrap/snowflake.sql) as `ACCOUNTADMIN`. It creates the sample sources, isolated development and production schemas, a shared X-Small warehouse, and a GitHub OIDC service user scoped to this repository's `main` branch.
2. Grant `DCM_ORDERS_DEV` to the Snowflake users developing the demo. In the linked Snowsight Git workspace, open `dcm/tpch-orders/manifest.yml` and choose the `DEV` target to plan and deploy development changes. Developers can use separate branches. The manifest defines a shared DEV deployment, so coordinate changes to that target.
3. Enable GitHub Actions and set the repository Actions secret `SNOWFLAKE_ACCOUNT` to your Snowflake account identifier (`ORG-ACCOUNT`). Require a PR for `main` if deployments should happen exclusively after review. The developer's GitHub token for editing from Snowsight is separate from the GitHub Actions workload identity. The deployment workflow uses no Snowflake password or private-key secret.

## Deployment and tests

PRs targeting `main` that change the demo run fixture tests against the model queries. Every merge to `main` triggers the production workflow, including merges with an empty DCM plan. The workflow reruns the fixture tests, plans the reviewed commit in Snowflake, blocks plans with DROP operations, deploys through DCM, then runs SQL smoke tests for uniqueness, valid fields, customer relationships, and mart reconciliation. A failed smoke test fails the workflow after deployment. Revert the change and merge the revert to redeploy a previous definition.

Query the result in Snowsight:

```sql
SELECT ORDER_MONTH, MARKET_SEGMENT, ORDER_COUNT, TOTAL_ORDER_VALUE
FROM DCM_ORDERS.PROD_MART.MART_MONTHLY_SEGMENT_ORDERS
ORDER BY ORDER_MONTH, MARKET_SEGMENT;

SHOW DYNAMIC TABLES IN DATABASE DCM_ORDERS;
```

Use `DEV_MART` to explore a development deployment. The refresh warehouse auto-suspends after 60 seconds of inactivity. Snowflake uses it for initial loads and subsequent refreshes.
