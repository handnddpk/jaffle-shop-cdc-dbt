# dbt build results

| status | count |
| --- | --- |
| fail | 1 |
| pass | 65 |
| success | 12 |
| warn | 4 |

## Tests that warned or failed

| status | rows | test |
| --- | --- | --- |
| fail | 31 | `assert_daily_revenue_matches_finance` |
| warn | 4 | `assert_cdc_payments_stream_not_silent` |
| warn | 24 | `assert_fulfilled_orders_have_a_payment` |
| warn | 2 | `relationships_orders_customer_id__customer_id__ref_customers_` |
| warn | 3 | `relationships_payments_order_id__order_id__ref_orders_` |
