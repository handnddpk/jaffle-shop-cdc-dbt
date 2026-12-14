-- Latest customers export, with PII replaced by salted hashes.
-- Names are dropped. Email and phone become hashes, so analysts can still count
-- distinct people or match records without seeing the values.
-- Raw values are only available in pii.customers_pii.

select
    cast(id as bigint)                  as customer_id,
    {{ hash_pii('email') }}             as email_hash,
    {{ hash_pii('phone') }}             as phone_hash,
    cast(is_test as boolean)            as is_test,
    cast(created_at as timestamp)       as created_at,
    cast(updated_at as timestamp)       as updated_at
from {{ source('app', 'customers') }}
