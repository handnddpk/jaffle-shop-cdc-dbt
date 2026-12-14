-- Our daily revenue next to Finance's figures, for the dates Finance covered.
-- One row per (date, payment method) seen on either side, with the differences.
-- The test assert_daily_revenue_matches_finance fails on every row where is_match is false.

with finance as (

    select * from {{ ref('finance_daily_revenue') }}

),

finance_window as (

    select min(order_date) as from_date, max(order_date) as to_date
    from finance

),

ours as (

    select fct.*
    from {{ ref('fct_daily_revenue') }} as fct
    cross join finance_window
    where fct.order_date between finance_window.from_date and finance_window.to_date

),

compared as (

    select
        coalesce(ours.order_date, finance.order_date)               as order_date,
        coalesce(ours.payment_method, finance.payment_method)       as payment_method,
        ours.order_count                                            as our_order_count,
        finance.order_count                                         as finance_order_count,
        coalesce(ours.order_count, 0) - coalesce(finance.order_count, 0) as order_count_diff,
        ours.amount                                                 as our_amount,
        finance.amount                                              as finance_amount,
        coalesce(ours.amount, 0) - coalesce(finance.amount, 0)      as amount_diff
    from ours
    full outer join finance
        on ours.order_date = finance.order_date
       and ours.payment_method = finance.payment_method

)

select
    *,
    order_count_diff = 0 and amount_diff = 0 as is_match
from compared
