with transactions as (
    select *
    from {{ ref('stg_transactions') }}
)

select
    account_id,
    event_date,
    count(*) as transaction_count,
    sum(amount) as total_amount,
    count(distinct merchant_id) as distinct_merchants,
    count(distinct country) as distinct_countries,
    count(distinct device_id) as distinct_devices,
    sum(case when status = 'declined' then 1 else 0 end) as declined_count,
    sum(case when status = 'declined' then 1 else 0 end) * 1.0
        / nullif(count(*), 0) as decline_rate
from transactions
group by account_id, event_date