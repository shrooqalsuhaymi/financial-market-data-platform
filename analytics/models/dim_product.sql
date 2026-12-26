SELECT
    product_id,
    base_currency,
    quote_currency

FROM {{ source('silver', 'products') }}