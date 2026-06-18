with source_data as (
    select * from {{ source('nyc_taxi_source', 'stg_yellow_tripdata') }}
)

select
    -- Relationship keys
    vendorid as vendor_id,
    ratecodeid as rate_code_id,
    pulocationid as pickup_location_id,
    dolocationid as dropoff_location_id,
    payment_type as payment_type_id,

    -- Timestamps
    tpep_pickup_datetime as pickup_datetime,
    tpep_dropoff_datetime as dropoff_datetime,

    -- Trip details
    passenger_count,
    trip_distance,
    store_and_fwd_flag,

    -- Financial components
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    total_amount,
    congestion_surcharge,
    airport_fee

from source_data

-- Data quality filters: exclude records that would break downstream models
where tpep_pickup_datetime is not null
  and tpep_dropoff_datetime is not null
  and fare_amount > 0
  and trip_distance > 0
  and pulocationid is not null
  and dolocationid is not null
