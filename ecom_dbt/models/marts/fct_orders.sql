-- One row per order: what was ordered, its latest status, and its payment outcome.
with placed as (
    select *
    from {{ ref('stg_orders') }}
    where event_type = 'order_placed'
      and order_id is not null
),

latest_status as (
    select
        order_id,
        event_type as status_event,
        event_ts   as status_ts
    from {{ ref('stg_orders') }}
    where event_type in ('order_shipped', 'order_cancelled')
      and order_id is not null
    qualify row_number() over (
        partition by order_id
        order by event_ts desc, kafka_offset desc
    ) = 1
),

latest_payment as (
    select
        order_id,
        event_type     as payment_event,
        payment_method,
        amount         as payment_amount
    from {{ ref('stg_payments') }}
    where order_id is not null
    qualify row_number() over (
        partition by order_id
        order by event_ts desc, kafka_offset desc
    ) = 1
)

select
    p.order_id,
    coalesce(p.customer_id, 'UNKNOWN')            as customer_id,
    p.product_id,
    p.event_ts::date                              as order_date,
    p.event_ts                                    as ordered_at,
    p.quantity,
    p.unit_price,
    p.quantity * p.unit_price                     as order_amount,
    case ls.status_event
        when 'order_shipped'   then 'shipped'
        when 'order_cancelled' then 'cancelled'
        else 'placed'
    end                                           as order_status,
    ls.status_ts                                  as status_updated_at,
    case lp.payment_event
        when 'payment_succeeded' then 'succeeded'
        when 'payment_failed'    then 'failed'
        else 'no_payment'
    end                                           as payment_status,
    lp.payment_method,
    lp.payment_amount,
    coalesce(lp.payment_event = 'payment_succeeded', false) as is_paid
from placed p
left join latest_status  ls on p.order_id = ls.order_id
left join latest_payment lp on p.order_id = lp.order_id