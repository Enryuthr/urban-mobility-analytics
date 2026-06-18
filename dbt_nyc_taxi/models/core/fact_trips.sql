{{ config(materialized='table') }}

with clean_trips as (
    select * from {{ ref('stg_nyc_taxi__trips') }}
),

numbered_trips as (
    select
        *,
        row_number() over (
            partition by
                vendor_id,
                pickup_datetime,
                dropoff_datetime,
                pickup_location_id,
                dropoff_location_id,
                payment_type_id,
                total_amount,
                trip_distance
            order by
                fare_amount,
                tip_amount,
                tolls_amount
        ) as duplicate_sequence
    from clean_trips
)

select
    md5(concat_ws(
        '|',
        vendor_id,
        pickup_datetime,
        dropoff_datetime,
        pickup_location_id,
        dropoff_location_id,
        payment_type_id,
        total_amount,
        trip_distance,
        duplicate_sequence
    )) as trip_id,

    pickup_datetime as datetime_id,
    pickup_location_id,
    dropoff_location_id,
    payment_type_id,
    vendor_id,
    rate_code_id,

    passenger_count,
    trip_distance,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    total_amount,
    congestion_surcharge,
    airport_fee,

    extract(epoch from (dropoff_datetime - pickup_datetime)) / 60 as trip_duration_minutes
from numbered_trips
