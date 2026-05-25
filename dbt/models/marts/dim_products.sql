with products as (
    select * from {{ ref('stg_products') }}
),

top as (
    select
        product_id,
        revenue_rank
    from gold.top_products
)

select
    p.id,
    p.sku,
    p.name,
    p.category,
    p.price,
    p.stock_qty,
    t.revenue_rank
from products p
left join top t
    on p.id = t.product_id
