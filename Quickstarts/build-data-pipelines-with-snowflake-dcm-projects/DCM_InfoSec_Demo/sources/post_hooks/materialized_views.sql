-- ### Insert-triggered materialized views
--
-- DCM does not manage materialized views yet, so this post-hook creates them
-- after every successful deploy. Post-hooks run on every deploy, so each
-- statement must be safe to repeat: CREATE ... IF NOT EXISTS leaves an
-- existing view alone. Never use CREATE OR REPLACE here: dropping an
-- insert-triggered materialized view stops the pipe that writes to its base
-- table.
--
-- The views are maintained as rows are ingested, in the same commit as the
-- pipe's target table, so there is no target lag and nothing to refresh.
-- They do not backfill rows loaded before they were created.
--
-- An insert-triggered materialized view reads a single table: no joins,
-- subqueries or other views.

CREATE MATERIALIZED VIEW IF NOT EXISTS DCM_DEMO_2_INFOSEC{{env_suffix}}.SECURITY.SUSPICIOUS_ACTIVITY
    REFRESH USING INSERT ONLY
    COMMENT = 'High-severity access events, maintained as they stream in'
AS
SELECT
    EVENT_TS,
    EVENT_TYPE,
    CA_ID,
    C_ID,
    ACCOUNT_STATUS,
    SRC_IP
FROM DCM_DEMO_2_INFOSEC{{env_suffix}}.SECURITY.ACCESS_EVENTS
WHERE SEVERITY = 'HIGH';

CREATE MATERIALIZED VIEW IF NOT EXISTS DCM_DEMO_2_INFOSEC{{env_suffix}}.SECURITY.ACCOUNT_RISK
    REFRESH USING INSERT ONLY
    COMMENT = 'Per-account event counts by severity, maintained as events stream in'
AS
SELECT
    CA_ID,
    C_ID,
    COUNT_IF(SEVERITY = 'HIGH')   AS HIGH_EVENTS,
    COUNT_IF(SEVERITY = 'MEDIUM') AS MEDIUM_EVENTS,
    COUNT(*)                      AS ALL_EVENTS,
    MAX(EVENT_TS)                 AS LAST_EVENT_TS
FROM DCM_DEMO_2_INFOSEC{{env_suffix}}.SECURITY.ACCESS_EVENTS
GROUP BY CA_ID, C_ID;
