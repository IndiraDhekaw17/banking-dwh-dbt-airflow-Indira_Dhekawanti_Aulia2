with trx as (
    select * from {{ ref('stg_transactions') }}
),

daily as (
    select
        account_id,
        date(transaction_date) as date,
        count(*) as transaction_count
    from trx
    group by account_id, date(transaction_date)
)

select * from daily
