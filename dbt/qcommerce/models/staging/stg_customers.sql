select
    customer_id,
    full_name,
    email,
    case when coalesce(dq_flags, '') like '%invalid_phone%' then null else phone end as phone,
    coalesce(dq_flags, '') not like '%invalid_phone%'                              as has_valid_phone,
    city,
    signup_ts,
    is_deleted,
    updated_at
from {{ source('silver', 'customers') }}
