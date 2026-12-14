-- Current version of every customer still present in the latest export. No raw PII.

select
    customer_id,
    email_hash,
    phone_hash,
    is_test,
    created_at,
    updated_at
from {{ ref('customers_history') }}
where is_current
  and not is_deleted_in_source
