with bronze as (

    select
        station_id,
        ingested_at_utc,
        source_file,
        from_json(
            raw_station_json,
            'STRUCT<
                id: STRING,
                commonName: STRING,
                placeType: STRING,
                lat: DOUBLE,
                lon: DOUBLE,
                additionalProperties: ARRAY<STRUCT<
                    key: STRING,
                    value: STRING,
                    modified: STRING
                >>
            >'
        ) as station_data
    from {{ source('bikepoint', 'bronze_bikepoint_raw') }}

),

exploded_props as (

    select
        bronze.station_id,
        bronze.ingested_at_utc,
        bronze.source_file,
        bronze.station_data.id as api_station_id,
        trim(regexp_replace(bronze.station_data.commonName, '\\s+,', ',')) as station_name,
        bronze.station_data.placeType as place_type,
        bronze.station_data.lat as latitude,
        bronze.station_data.lon as longitude,
        prop.key as prop_key,
        nullif(trim(prop.value), '') as prop_value,
        try_cast(prop.modified as timestamp) as prop_modified_utc
    from bronze
    cross join lateral explode(bronze.station_data.additionalProperties) as t(prop)

),

pivoted as (

    select
        station_id,
        ingested_at_utc,
        source_file,
        api_station_id,
        station_name,
        place_type,
        latitude,
        longitude,
        max(case when prop_key = 'TerminalName' then prop_value end) as terminal_code,
        max(case when prop_key = 'Installed' then try_cast(prop_value as boolean) end) as is_installed,
        max(case when prop_key = 'Locked' then try_cast(prop_value as boolean) end) as is_locked,
        max(case when prop_key = 'Temporary' then try_cast(prop_value as boolean) end) as is_temporary,
        max(case when prop_key = 'NbBikes' then try_cast(prop_value as int) end) as bikes_available,
        max(case when prop_key = 'NbStandardBikes' then try_cast(prop_value as int) end) as standard_bikes_available,
        max(case when prop_key = 'NbEBikes' then try_cast(prop_value as int) end) as ebikes_available,
        max(case when prop_key = 'NbEmptyDocks' then try_cast(prop_value as int) end) as empty_docks,
        max(case when prop_key = 'NbDocks' then try_cast(prop_value as int) end) as reported_docks,
        max(case when prop_key = 'InstallDate' then to_timestamp(try_cast(prop_value as bigint) / 1000.0) end) as installed_at_utc,
        max(case when prop_key = 'RemovalDate' then to_timestamp(try_cast(prop_value as bigint) / 1000.0) end) as removed_at_utc,
        max(prop_modified_utc) as last_property_modified_utc
    from exploded_props
    group by
        station_id,
        ingested_at_utc,
        source_file,
        api_station_id,
        station_name,
        place_type,
        latitude,
        longitude

)

select * from pivoted