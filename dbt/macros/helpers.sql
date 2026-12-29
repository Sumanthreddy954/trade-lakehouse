{# Use "silver" and "gold" as schema names, without dbt's default prefix. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name or target.schema }}
{%- endmacro %}

{# "1,000,000" and the capped form "250,000,000+" both become numbers. #}
{% macro to_number(column) -%}
    case when not {{ is_unknown_amount(column) }}
        then try_cast(rtrim(replace(trim({{ column }}), ',', ''), '+') as decimal(30, 4)) end
{%- endmacro %}

{% macro to_utc(column) -%}
    (try_cast({{ column }} as timestamptz) at time zone 'UTC')
{%- endmacro %}

{# Twenty nines, a point and five nines is the official code for "not available": CFTC technical
   specification for parts 43 and 45, footnote 50. Only that exact value. A large amount is an
   amount. #}
{% macro is_unknown_amount(column) -%}
    coalesce(replace(trim({{ column }}), ',', '') = '99999999999999999999.99999', false)
{%- endmacro %}
