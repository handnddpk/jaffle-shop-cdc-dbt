-- An order that has been shipped (or gone further) must have been paid for.
-- Returns fulfilled orders with no payment at all in the warehouse.
-- Warn: this points at missing payment events, not at a bug in our models.

{{ config(severity = 'warn') }}

select
    orders.order_id,
    orders.status,
    orders.created_at
from {{ ref('orders') }} as orders
left join {{ ref('payments') }} as payments
    on orders.order_id = payments.order_id
where not orders.is_deleted
  and orders.status in ('shipped', 'completed', 'return_pending', 'returned')
  and payments.payment_id is null
order by orders.created_at
