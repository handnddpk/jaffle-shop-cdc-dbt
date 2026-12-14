-- Our daily revenue must equal Finance's figures (pulled straight from the app
-- database) for every date and payment method Finance covered.
-- Returns one row per (date, method) that differs. See README for the known gap.

select *
from {{ ref('revenue_vs_finance') }}
where not is_match
order by order_date, payment_method
