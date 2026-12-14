-- One row per distinct CDC event on payments, typed and renamed.
-- Kafka redelivers events, so the same event_id can land more than once. Keep the
-- first copy that landed.
--
-- Columns the source team adds later (gateway arrived in batch 2) are passed
-- through as text by the "* exclude" below. That way a new column reaches the
-- current-state model without a code change, where on_schema_change adds it.

with source as (

    select * from {{ source('cdc', 'payments') }}

),

typed as (

    select
        event_id,
        cast(kafka_offset as bigint)        as kafka_offset,
        op,
        cast(lsn as bigint)                 as lsn,
        cast(source_ts as timestamp)        as source_ts,
        cast(ingested_at as timestamp)      as ingested_at,

        cast(id as bigint)                  as payment_id,
        cast(order_id as bigint)            as order_id,
        payment_method,
        cast(amount as bigint)              as amount_cents,
        status,
        cast(created_at as timestamp)       as created_at,
        cast(updated_at as timestamp)       as updated_at,

        -- any column added to the source later
        * exclude (
            event_id, kafka_offset, op, lsn, source_ts, ingested_at,
            id, order_id, payment_method, amount, status, created_at, updated_at,
            _source_file, _loaded_at
        )
    from source

)

select *
from typed
qualify row_number() over (partition by event_id order by ingested_at, kafka_offset) = 1
