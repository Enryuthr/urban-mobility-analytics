{{ config(materialized='table') }}

with trip_locations as (
    select pickup_location_id as location_id
    from {{ ref('stg_nyc_taxi__trips') }}

    union

    select dropoff_location_id as location_id
    from {{ ref('stg_nyc_taxi__trips') }}
),

taxi_zone_lookup as (
    select * from {{ ref('taxi_zone_lookup') }}
)

select
    trip_locations.location_id,
    coalesce(taxi_zone_lookup.borough, 'Unknown') as borough,
    coalesce(taxi_zone_lookup.zone, 'Unknown') as zone,
    coalesce(taxi_zone_lookup.service_zone, 'Unknown') as service_zone
from trip_locations
left join taxi_zone_lookup
    on trip_locations.location_id = taxi_zone_lookup.locationid
where trip_locations.location_id is not null
