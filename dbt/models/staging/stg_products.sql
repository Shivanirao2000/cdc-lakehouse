select
    id,
    sku,
    name,
    category,
    price,
    stock_qty
from silver.products
where is_deleted = false
