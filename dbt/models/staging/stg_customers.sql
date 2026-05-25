select
    id,
    email,
    full_name,
    country,
    tier,
    created_at,
    event_ts
from silver.customers
where is_deleted = false
