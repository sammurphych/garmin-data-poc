select record_type, record_id, record_date, description, deleted_at
from health.core.fct_deleted_records
order by deleted_at desc, record_date desc
