---
title: Activities
---

```sql types
select distinct activity_type from motherduck.activities order by 1
```

<ButtonGroup name=unit title="Units" defaultValue="km">
  <ButtonGroupItem valueLabel="km" value="km" />
  <ButtonGroupItem valueLabel="miles" value="mi" />
</ButtonGroup>

<Dropdown data={types} name=activity_type value=activity_type multiple=true selectAllByDefault=true title="Activity type" />

```sql filtered
select
  start_time_local,
  activity_name,
  activity_type,
  round(case when '${inputs.unit}' = 'mi' then distance_mi else distance_km end, 2) as distance,
  round(moving_minutes, 1)    as moving_minutes,
  -- In days, so fmt="[m]:ss" shows minutes and seconds.
  case when '${inputs.unit}' = 'mi' then pace_min_per_mi else pace_min_per_km end / 1440 as pace,
  avg_hr,
  training_load
from motherduck.activities
where activity_type in ${inputs.activity_type.value}
order by start_time_local desc
```

<DataTable data={filtered} rows=25 search=true>
  <Column id=start_time_local />
  <Column id=activity_name />
  <Column id=activity_type />
  <Column id=distance title={`Distance (${inputs.unit})`} />
  <Column id=moving_minutes />
  <Column id=pace title={`Pace /${inputs.unit}`} fmt="[m]:ss" align=right />
  <Column id=avg_hr />
  <Column id=training_load />
</DataTable>
