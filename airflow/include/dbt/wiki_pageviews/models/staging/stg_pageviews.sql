with source as (
    select * from {{ source('silver','pageviews')}}
    {% if target.name == 'ci' %}
    where view_date = '{{ var("process_date") }}' and  hour(view_hour_utc) = 0
    {% endif %}

),

renamed as (
    select
        domain_code,
        page_title,
        view_hour_utc,
        view_date,
        view_count
    from source
)

select * from renamed