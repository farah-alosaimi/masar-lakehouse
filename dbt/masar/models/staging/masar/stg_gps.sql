with source as (
    select * from {{ source('bronze', 'gps') }}
),

transformed as (
    select
        -- المعرفات (Keys)
        cast(driver_id as string)          as driver_id,
        cast(trip_id as string)            as trip_id,

        -- الإحداثيات والسرعة (Numerical / Spatial Data)
        cast(lat as double)                as lat,
        cast(lon as double)                as lon,
        cast(speed_kmh as double)          as speed_kmh,

        -- التوقيت (Timestamps)
        cast(timestamp as timestamp)       as recorded_at,

        -- أعمدة التتبع والـ Lineage
        cast(_ingested_at as timestamp)    as _ingested_at,
        cast(_source_file as string)       as _source_file
    from source
)

select * from transformed