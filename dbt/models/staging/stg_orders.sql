select
    id,
    customer_id,
    status,
    total_amount,
    created_at,
    updated_at,
    event_ts
from silver.orders
where is_deleted = false
