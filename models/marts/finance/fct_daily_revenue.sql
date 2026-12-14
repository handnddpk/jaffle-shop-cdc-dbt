-- Daily revenue by order date and payment method, using Finance's rules:
--   - grouped by the UTC date of the ORDER's created_at (not the payment's)
--   - only payments whose current status is success
--   - excludes returned orders, deleted orders and orders of test customers
--   - order_count = distinct orders, amount = sum of payments in dollars
--
-- An order paid with two methods counts once under each method, so order_count
-- must not be summed across methods.
--
-- Rebuilt in full on every run: a late event (a return, a late payment) changes
-- revenue for past dates, and the whole history is small.

with payments as (

    select * from {{ ref('payments') }}
    where not is_deleted
      and status = 'success'

),

orders as (

    select * from {{ ref('orders') }}
    where not is_deleted
      and status <> 'returned'

),

customers as (

    select customer_id, is_test from {{ ref('customers') }}

)

select
    cast(orders.created_at as date)                         as order_date,
    payments.payment_method,
    count(distinct orders.order_id)                         as order_count,
    cast(sum(payments.amount_cents) * 0.01 as decimal(18, 2)) as amount
from payments
inner join orders
    on payments.order_id = orders.order_id
-- Left join: three orders belong to customers missing from the export (900-902).
-- We only know test accounts by the flag, so an unknown customer is not a test one.
left join customers
    on orders.customer_id = customers.customer_id
where not coalesce(customers.is_test, false)
group by all
