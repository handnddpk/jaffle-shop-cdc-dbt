-- Current state of every order: one row per order_id, as the app database has it now.
-- Deleted orders stay as tombstones (is_deleted = true). See macros/cdc_current_state.sql.

{{
    config(
        materialized = 'incremental',
        unique_key = 'order_id',
        incremental_strategy = 'delete+insert',
        on_schema_change = 'append_new_columns'
    )
}}

{{ cdc_current_state(ref('stg_cdc__orders'), 'order_id') }}
