-- Catch a CDC connector that silently stops for one table.
-- Every new order is paid within minutes, so an hour with new orders but no
-- payment events at all means payment changes were not captured.
-- Warn rather than error: the models are still correct for the events we have,
-- and Finance should get numbers while the gap is backfilled.

{{ config(severity = 'warn') }}

with order_inserts as (

    select date_trunc('hour', source_ts) as hour, count(*) as new_orders
    from {{ ref('stg_cdc__orders') }}
    where op = 'c'
    group by 1

),

payment_events as (

    select date_trunc('hour', source_ts) as hour, count(*) as payment_events
    from {{ ref('stg_cdc__payments') }}
    where op <> 'r'
    group by 1

)

select
    order_inserts.hour,
    order_inserts.new_orders,
    coalesce(payment_events.payment_events, 0) as payment_events
from order_inserts
left join payment_events
    on order_inserts.hour = payment_events.hour
where order_inserts.new_orders >= 5
  and payment_events.payment_events is null
order by 1
