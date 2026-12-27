select
    nation,
    cast(holiday_date as date) as holiday_date,
    title
from {{ source('raw', 'bank_holidays') }}
qualify row_number() over (partition by nation, holiday_date order by loaded_at desc) = 1
