{{
    config(
        materialized='table',
        tags=['staging', 'products']
    )
}}

with source as (
    select * from {{ source('food_intelligence', 'openfoodfacts_raw') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by code
            order by last_modified_t desc, completeness desc
        ) as row_num
    from source
    where
        code is not null
        and code != ''
        and last_modified_t is not null
    qualify row_num = 1
),

cleaned as (
    select
        -- Primary key
        deduped.code as product_code,
        deduped.categories_properties.ciqual_food_code,
        deduped.categories_properties.agribalyse_food_code,
        deduped.categories_properties.agribalyse_proxy_food_code,

        -- Product identification
        p_name.element.text as main_product_name,
        deduped.brands,
        deduped.categories_tags.list as categories_list_raw,

        -- Nutrition per 100g (base units)
        nm.element.name as nutrient_name,
        {{ safe_cast_numeric("nm.element.`100g`") }} as nutrient_qty_100g,

        -- Additives, Allergens and traces (complex types)
        deduped.additives_tags.list as additives_list_raw,
        deduped.allergens_tags.list as allergens_list_raw,
        deduped.traces_tags.list as traces_list_raw,

        -- Text fields
        i.element.text as ingredients_text,
        deduped.ingredients_tags.list as ingredients_list_raw,
        deduped.packaging,
        deduped.serving_quantity,
        deduped.serving_size,

        -- Geographic and language
        deduped.countries_tags.list as countries_list_raw,
        deduped.lang as languages,

        -- Metadata
        timestamp_seconds(cast(deduped.created_t as int64)) as created_at,
        timestamp_seconds(cast(deduped.last_modified_t as int64))
            as last_modified_at,
        trim(deduped.creator) as creator,
        trim(deduped.last_modified_by) as last_modified_by,

        -- DBT metadata
        current_timestamp() as dbt_loaded_at

    from deduped,
        unnest(deduped.product_name.list) as p_name,
        unnest(deduped.nutriments.list) as nm,
        unnest(deduped.ingredients_text.list) as i
    where
        p_name.element.lang = 'main'
        and i.element.lang = 'main'
),

pivoted as (
    select
        product_code,
        ciqual_food_code,
        agribalyse_food_code,
        agribalyse_proxy_food_code,
        main_product_name,
        brands,
        categories_list_raw,
        additives_list_raw,
        traces_list_raw,
        allergens_list_raw,
        ingredients_text,
        ingredients_list_raw,
        packaging,
        serving_quantity,
        serving_size,
        countries_list_raw,
        languages,
        created_at,
        last_modified_at,
        creator,
        last_modified_by,
        dbt_loaded_at,
        max(if(nutrient_name = 'energy-kcal', nutrient_qty_100g, null))
            as energy_kcal_100g,
        max(if(nutrient_name = 'fat', nutrient_qty_100g, null)) as fat_100g,
        max(if(nutrient_name = 'saturated-fat', nutrient_qty_100g, null))
            as saturated_fat_100g,
        max(if(nutrient_name = 'carbohydrates', nutrient_qty_100g, null))
            as carbohydrates_100g,
        max(if(nutrient_name = 'sugars', nutrient_qty_100g, null))
            as sugars_100g,
        max(if(nutrient_name = 'fiber', nutrient_qty_100g, null)) as fiber_100g,
        max(if(nutrient_name = 'proteins', nutrient_qty_100g, null))
            as proteins_100g,
        max(if(nutrient_name = 'salt', nutrient_qty_100g, null)) as salt_100g,
        max(if(nutrient_name = 'sodium', nutrient_qty_100g, null))
            as sodium_100g
    from cleaned
    group by
        1,  -- product_code
        2,  -- ciqual_food_code
        3,  -- agribalyse_food_code
        4,  -- agribalyse_proxy_food_code
        5,  -- main_product_name
        6,  -- brands
        7,  -- categories_list_raw
        8,  -- additives_list_raw
        9,  -- traces_list_raw
        10, -- allergens_list_raw
        11, -- ingredients_text
        12, -- ingredients_list_raw
        13, -- packaging
        14, -- serving_quantity
        15, -- serving_size
        16, -- countries_list_raw
        17, -- languages
        18, -- created_at
        19, -- last_modified_at
        20, -- creator
        21, -- last_modified_by
        22  -- dbt_loaded_at
)

select * from pivoted
