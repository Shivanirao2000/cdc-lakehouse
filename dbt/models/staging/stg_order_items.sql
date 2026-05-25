select
    id,
    order_id,
    product_id,
    quantity,
    unit_price,
    (quantity * unit_price) as extended_price
from silver.order_items
where is_deleted = false
