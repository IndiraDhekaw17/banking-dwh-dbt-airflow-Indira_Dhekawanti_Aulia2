with source as (
    select * from {{ source('raw', 'accounts') }}
),

cleaned as (
    select
        account_id,
        customer_id,        -- penting untuk relasi ke dim_customer
        account_number,
        account_type,
        account_status,
        open_date,
        close_date,
        branch_id,
        branch_name,
        interest_rate,
        minimum_balance,
        current_balance,
        currency,
        last_transaction_date
    from source
)

select * from cleaned
