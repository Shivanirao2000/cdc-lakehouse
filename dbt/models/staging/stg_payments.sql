select
    id,
    order_id,
    method,
    status,
    amount,
    paid_at
from silver.payments
where is_deleted = false
