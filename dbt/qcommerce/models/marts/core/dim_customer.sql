-- Current view of each customer. Soft-deleted customers stay (their orders still exist)
-- but are flagged, and their personal fields are blanked.
select
    customer_id,
    case when is_deleted then null else full_name end    as full_name,
    case when is_deleted then null else email end        as email,
    case when is_deleted then null else phone end        as phone,
    has_valid_phone,
    city,
    signup_ts,
    cast({{ to_ist('signup_ts') }} as date)              as signup_date_ist,
    is_deleted
from {{ ref('stg_customers') }}
