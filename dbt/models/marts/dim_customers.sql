with customers as (
    select * from {{ ref('stg_customers') }}
),

ltv as (
    select
        customer_id,
        total_ltv,
        ltv_tier
    from gold.customer_ltv
)

select
    c.id,
    c.email,
    c.full_name,
    c.country,
    c.tier,
    c.created_at,
    c.event_ts,
    l.total_ltv,
    l.ltv_tier
from customers c
left join ltv l
    on c.id = l.customer_id
