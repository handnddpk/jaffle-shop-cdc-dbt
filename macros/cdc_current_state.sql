{#
    Turn a stream of CDC events (one row per change, already deduplicated on
    event_id in staging) into one row per record holding its latest state.

    Rules:
    - The latest state is the event with the highest LSN for the key. LSN is the
      only reliable order: events arrive out of Kafka order, and delete events can
      carry an earlier source_ts than the update before them.
    - LSN is compared only within one key. It is not a usable global watermark here.
    - Deletes are kept as tombstones (is_deleted = true). If a deleted row were
      removed from the table, a stale update arriving later would have nothing to
      lose against and would bring the row back.

    Incremental runs:
    - New events are those whose ingested_at is after the table's high-water mark,
      minus a lookback window (var cdc_lookback_hours).
    - For every key touched by a new event, the row already in the table competes
      with the new events on LSN. A late event older than what we hold loses.
    - The winner per key replaces the old row (delete+insert on unique_key).
    - "union all by name" lets a column that only exists in new events (e.g.
      payments.gateway) flow in; on_schema_change adds it to the table.
#}
{% macro cdc_current_state(events, key) %}

with new_events as (

    select
        * exclude (event_id, kafka_offset, op, lsn, source_ts, ingested_at),
        op = 'd'        as is_deleted,
        lsn             as cdc_lsn,
        op              as cdc_op,
        event_id        as cdc_event_id,
        source_ts       as cdc_source_ts,
        ingested_at     as cdc_ingested_at
    from {{ events }}

    {% if is_incremental() %}
    where ingested_at > (
        select max(cdc_ingested_at) - interval '{{ var("cdc_lookback_hours") }} hours'
        from {{ this }}
    )
    {% endif %}

),

candidates as (

    select * from new_events

    {% if is_incremental() %}
    union all by name

    select * from {{ this }}
    where {{ key }} in (select {{ key }} from new_events)
    {% endif %}

)

select *
from candidates
qualify row_number() over (
    partition by {{ key }}
    order by cdc_lsn desc, cdc_event_id desc
) = 1

{% endmacro %}
