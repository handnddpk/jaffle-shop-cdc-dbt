{#
    Pseudonymise a PII value: salted SHA-256 of the normalised value.

    - Normalising first (trim, lower case) means the same email always gives the
      same hash, so analysts can still count or join on it.
    - The salt comes from an environment variable and is never stored in the repo.
      Without it, anyone could hash a list of known emails and match them.
    - The build fails if the salt is missing, rather than hashing without it.

    This is pseudonymisation, not anonymisation: whoever holds the salt can
    re-identify people, so the hashes are still personal data under GDPR.
#}
{% macro hash_pii(column) -%}
    case
        when {{ column }} is null then null
        else sha256(lower(trim({{ column }})) || '{{ env_var("DBT_PII_HASH_SALT") }}')
    end
{%- endmacro %}
