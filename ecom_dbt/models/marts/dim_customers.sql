-- One row per customer, showing their latest known details.
-- An 'UNKNOWN' row catches orders whose customer_id was missing in the source.
with latest as (
    select
        customer_id,
        customer_name,
        email,
        city,
        event_ts as last_updated_at
    from {{ ref('stg_customers') }}
    where customer_id is not null
    qualify row_number() over (
        partition by customer_id
        order by event_ts desc, kafka_offset desc
    ) = 1
),

first_seen as (
    select customer_id, min(event_ts) as first_seen_at
    from {{ ref('stg_customers') }}
    where customer_id is not null
    group by customer_id
)

select
    l.customer_id,
    l.customer_name,
    l.email,
    l.city,
    f.first_seen_at,
    l.last_updated_at
from latest l
join first_seen f on l.customer_id = f.customer_id

union all

select
    'UNKNOWN'                    as customer_id,
    'Unknown customer'           as customer_name,
    null::string                 as email,
    null::string                 as city,
    null::timestamp_ntz          as first_seen_at,
    null::timestamp_ntz          as last_updated_at