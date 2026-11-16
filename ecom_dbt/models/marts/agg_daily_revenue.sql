-- Pre-summed table for fast dashboard charts: one row per day.
-- net_revenue counts only orders that were paid and not cancelled.
select
    order_date,
    count(*)                                                                as orders,
    count_if(order_status = 'cancelled')                                    as cancelled_orders,
    count_if(payment_status = 'failed')                                     as failed_payments,
    sum(order_amount)                                                       as gross_order_value,
    sum(case when order_status != 'cancelled' and is_paid
             then order_amount else 0 end)                                  as net_revenue
from {{ ref('fct_orders') }}
group by order_date