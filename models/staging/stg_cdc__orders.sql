-- One row per distinct CDC event on orders, typed and renamed.
-- Kafka redelivers events (and replayed 60 of them between the two batches), so
-- the same event_id can land more than once. Keep the first copy that landed.

with source as (

    select * from {{ source('cdc', 'orders') }}

),

typed as (

    select
        event_id,
        cast(kafka_offset as bigint)        as kafka_offset,
        op,
        cast(lsn as bigint)                 as lsn,
        cast(source_ts as timestamp)        as source_ts,
        cast(ingested_at as timestamp)      as ingested_at,

        cast(id as bigint)                  as order_id,
        cast(user_id as bigint)             as customer_id,
        status,
        cast(created_at as timestamp)       as created_at,
        cast(updated_at as timestamp)       as updated_at
    from source

)

select *
from typed
qualify row_number() over (partition by event_id order by ingested_at, kafka_offset) = 1
