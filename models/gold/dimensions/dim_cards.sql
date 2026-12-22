SELECT
    card_id,
    account_id,
    card_type,
    card_network,
    card_status,
    issued_date

FROM {{ ref('cards') }}