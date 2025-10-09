{% macro calculate_completeness_score() %}
    /*
    Calculate a completeness score (0-100) based on the presence
    and quality of key fields
    */
    (
        -- Product identification (20 points)
        case when product_name is not null and length(trim(product_name)) > 0 then 10 else 0 end +
        case when brands is not null and length(trim(brands)) > 0 then 8 else 0 end +

        -- Categorization (8 points)
        case when categories is not null and length(trim(categories)) > 0 then 8 else 0 end +

        -- Nutrition basics (28 points)
        case when energy_100g is not null and energy_100g > 0 then 7 else 0 end +
        case when proteins_100g is not null then 7 else 0 end +
        case when fat_100g is not null then 7 else 0 end +
        case when carbohydrates_100g is not null then 7 else 0 end +

        -- Allergen information (9 points)
        case when allergens is not null and length(trim(allergens)) > 0 then 9 else 0 end +

        -- Additional details (20 points)
        case when ingredients_text is not null and length(trim(ingredients_text)) > 10 then 6 else 0 end +
        case when packaging is not null and length(trim(packaging)) > 0 then 5 else 0 end +
        case when serving_size is not null and length(trim(serving_size)) > 0 then 4 else 0 end +
        case when countries is not null and length(trim(countries)) > 0 then 5 else 0 end +

        -- Image availability (15 points)
        case when image_url is not null and length(trim(image_url)) > 0 then 8 else 0 end +
        case when image_nutrition_url is not null then 7 else 0 end
    ) as completeness_score
{% endmacro %}


{% macro safe_cast_numeric(column_name, default_value=0) %}
    /*
    Safely cast a column to numeric, handling nulls and invalid values
    */
    case
        when {{ column_name }} is null then {{ default_value }}
        when safe_cast({{ column_name }} as float64) is null then {{ default_value }}
        else safe_cast({{ column_name }} as float64)
    end
{% endmacro %}


{% macro parse_allergens(allergen_column) %}
    /*
    Parse allergen string into array and standardize format
    */
    array(
        select trim(lower(allergen))
        from unnest(split({{ allergen_column }}, ',')) as allergen
        where length(trim(allergen)) > 0
    )
{% endmacro %}
