with source as (
    select * from {{ source('raw', 'transactions') }}
),

cleaned as (
    select
        transaction_id,
        account_id,
        transaction_date,
        transaction_time,
        transaction_type,
        amount,
        balance_after,
        merchant_name,
        merchant_category,
        channel,
        location,
        description,
        status
    from source
)

select * from cleaned
