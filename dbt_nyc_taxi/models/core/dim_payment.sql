{{ config(materialized='table') }}

with distinct_payments as (
    select distinct payment_type_id from {{ ref('stg_nyc_taxi__trips') }}
)

select
    payment_type_id,
    case payment_type_id
        when 1 then 'Credit Card'
        when 2 then 'Cash'
        when 3 then 'No Charge'
        when 4 then 'Dispute'
        when 5 then 'Unknown'
        when 6 then 'Voided Trip'
        else 'Unknown'
    end as payment_type_name
from distinct_payments