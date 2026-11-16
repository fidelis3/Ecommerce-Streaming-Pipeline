-- Calendar table: one row per day, so Power BI can group by month, weekday, etc.
with days as (
    select dateadd(day, seq4(), '2026-01-01'::date) as date_day
    from table(generator(rowcount => 1096))   -- 2026-01-01 through 2028-12-31
)

select
    date_day,
    year(date_day)                     as year,
    quarter(date_day)                  as quarter,
    month(date_day)                    as month,
    monthname(date_day)                as month_name,
    dayofweekiso(date_day)             as day_of_week,
    dayname(date_day)                  as day_name,
    dayofweekiso(date_day) in (6, 7)   as is_weekend
from days