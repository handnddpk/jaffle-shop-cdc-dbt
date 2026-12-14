-- Every version of every customer, with the period it was valid for.
-- Only changes visible between two daily exports are captured: if a customer
-- changed twice in one day, only the last change is seen.

{{ config(materialized = 'view') }}

select
    customer_id,
    email_hash,
    phone_hash,
    is_test,
    created_at,
    updated_at,
    dbt_valid_from                                  as valid_from,
    dbt_valid_to                                    as valid_to,
    dbt_valid_to is null                            as is_current,
    coalesce(dbt_is_deleted = 'True', false)        as is_deleted_in_source
from {{ ref('customers_snapshot') }}
