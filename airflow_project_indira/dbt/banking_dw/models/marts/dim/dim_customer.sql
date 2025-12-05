select
    row_number() over(order by customer_id) as customer_key,
    *
from {{ ref('stg_customers') }}
