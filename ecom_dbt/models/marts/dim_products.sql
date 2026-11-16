-- One row per product, taken from the order_placed events.
select
    product_id,
    product_name,
    unit_price as current_unit_price
from {{ ref('stg_orders') }}
where event_type = 'order_placed'
  and product_id is not null
qualify row_number() over (
    partition by product_id
    order by event_ts desc, kafka_offset desc
) = 1