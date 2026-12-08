{{ config(materialized='table') }}

{{ daily_calendar(var('calendar_start', '2000-01-01'), var('calendar_end', '2100-12-31')) }}
