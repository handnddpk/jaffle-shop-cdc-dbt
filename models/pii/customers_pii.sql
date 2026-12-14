-- The only model that exposes raw customer PII. It lives in its own schema so access
-- can be granted to a small group (var pii_readers). DuckDB has no GRANT, so the
-- grant is only applied on warehouses that support it.
-- To serve a deletion request, remove the customer from the source and rebuild:
-- every other model holds hashes only.

{{
    config(
        grants = ({} if target.type == 'duckdb' else {'select': var('pii_readers')})
    )
}}

select
    cast(id as bigint)      as customer_id,
    first_name,
    last_name,
    email,
    phone,
    {{ hash_pii('email') }} as email_hash,
    {{ hash_pii('phone') }} as phone_hash
from {{ source('app', 'customers') }}
