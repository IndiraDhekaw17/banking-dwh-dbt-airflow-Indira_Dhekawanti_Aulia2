with transactions as (
    select * from {{ ref('stg_transactions') }}
)

select
    row_number() over(order by transaction_id) as transaction_key,
    transaction_id,
    account_id,
    transaction_date,
    transaction_time,
    amount
from transactions
