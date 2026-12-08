-- Evidence can't build from a query that returns no rows (it writes an unreadable Parquet file), so while
-- nothing is deleted this returns one empty row, with no record_type, which the Data quality page leaves out.
select record_type, record_id, record_date, description, deleted_at
from health.core.fct_deleted_records
union all
select null, null, null, null, null
where not exists (select 1 from health.core.fct_deleted_records)
order by deleted_at desc nulls last, record_date desc
