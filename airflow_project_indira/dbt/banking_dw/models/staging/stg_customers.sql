with source as (
    select * from {{ source('raw', 'customers') }}
),

cleaned as (
    select
        customer_id,
        first_name,
        last_name,
        date_of_birth,
        gender,
        email,
        phone,
        address,
        city,
        province,
        postal_code,
        occupation,
        income_level,
        risk_rating,
        registration_date,
        last_updated
    from source
)

select * from cleaned
