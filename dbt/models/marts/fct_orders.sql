with orders as (
    select * from {{ ref('stg_orders') }}
),

payments as (
    select * from {{ ref('stg_payments') }}
)

select
    o.id               as order_id,
    o.customer_id,
    o.status           as order_status,
    o.total_amount,
    o.created_at       as order_created_at,
    o.updated_at       as order_updated_at,
    o.event_ts         as order_event_ts,
    p.id               as payment_id,
    p.method           as payment_method,
    p.status           as payment_status,
    p.amount           as payment_amount,
    p.paid_at
from orders o
left join payments p
    on o.id = p.order_id
