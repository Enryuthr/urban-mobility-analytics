{{ config(materialized='table') }}

with base_trips as (
    select distinct pickup_datetime from {{ ref('stg_nyc_taxi__trips') }}
)

select
    pickup_datetime as datetime_id,
    extract(hour from pickup_datetime) as hour,
    extract(day from pickup_datetime) as day,
    extract(dow from pickup_datetime) as day_of_week,
    to_char(pickup_datetime, 'Day') as day_name,
    extract(month from pickup_datetime) as month,
    extract(year from pickup_datetime) as year
from base_trips
