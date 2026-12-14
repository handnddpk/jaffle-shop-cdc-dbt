-- Current state of every payment: one row per payment_id, as the app database has it now.
-- Deleted payments stay as tombstones (is_deleted = true). See macros/cdc_current_state.sql.
-- gateway was added to the source mid-week: append_new_columns adds it here on the
-- first run that sees it. Rows whose latest event predates the column keep NULL.

{{
    config(
        materialized = 'incremental',
        unique_key = 'payment_id',
        incremental_strategy = 'delete+insert',
        on_schema_change = 'append_new_columns'
    )
}}

{{ cdc_current_state(ref('stg_cdc__payments'), 'payment_id') }}
