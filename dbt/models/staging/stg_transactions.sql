with source as (
    select *
    from bronze_transactions
    where event_type = 'card_transaction'
)

select
    event_id,
    transaction_id,
    account_id,
    merchant_id,
    merchant_category,
    amount,
    currency,
    country,
    device_id,
    channel,
    status,
    occurred_at,
    ingested_at,
    event_date
from source
where event_id is not null
  and amount > 0