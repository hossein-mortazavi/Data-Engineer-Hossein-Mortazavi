select
    order_id,
    customer_id,
    order_date,
    product,
    quantity,
    unit_price,
    order_total,
    case
        when order_total >= 100 then 'high_value'
        when order_total >= 50 then 'medium_value'
        else 'standard'
    end as order_value_segment
from {{ ref('stg_orders') }}
