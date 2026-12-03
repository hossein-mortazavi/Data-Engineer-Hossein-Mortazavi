select
    order_id,
    customer_id,
    order_date,
    product,
    quantity,
    unit_price,
    order_total
from {{ source('warehouse', 'raw_orders') }}
