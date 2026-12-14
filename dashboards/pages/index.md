---
title: Running
---

Best efforts are the fastest stretch of each distance inside any run, from the per-second recordings,
so a half marathon also sets a best 5 km and 10 km. Rides recorded as runs are left out.

<ButtonGroup name=unit title="Units" defaultValue="km">
  <ButtonGroupItem valueLabel="km" value="km" />
  <ButtonGroupItem valueLabel="miles" value="mi" />
</ButtonGroup>

<!-- inputs.unit is 'km' or 'mi'. The models have a _km and a _mi column for every distance and pace, and
     the queries pick one; per-mile splits come from their own model, as a mile split isn't a km split rescaled.
     Charts get times and paces in days, because fmt="[m]:ss" (Excel's time format) reads a number as days.
     So 3.96 min/km shows as 3:58. echartsOptions puts the axis ticks on whole steps, such as every 15 seconds. -->

## Personal bests

```sql pbs
with best as (
  select effort, effort_km, arg_min(activity_id, best_seconds) as activity_id,
    round(min(best_seconds))::int as secs,
    round(60 * min(case when '${inputs.unit}' = 'mi' then pace_min_per_mi else pace_min_per_km end))::int as pace_secs
  from motherduck.best_efforts
  group by effort, effort_km
)
select
  b.effort,
  -- Whole seconds first: DuckDB rounds when casting to an integer, so 2.6 minutes would show as 3.
  case when b.secs >= 3600
    then printf('%d:%02d:%02d', b.secs // 3600, b.secs % 3600 // 60, b.secs % 60)
    else printf('%d:%02d', b.secs // 60, b.secs % 60) end                           as time,
  printf('%d:%02d', b.pace_secs // 60, b.pace_secs % 60)                            as pace,
  e.activity_date                                                                as date,
  e.activity_name                                                                as run
from best b
join motherduck.best_efforts e on e.activity_id = b.activity_id and e.effort = b.effort
order by b.effort_km
```

<DataTable data={pbs} rows=all>
  <Column id=effort />
  <Column id=time align=right />
  <Column id=pace title={`Pace /${inputs.unit}`} align=right />
  <Column id=date fmt="d mmm yyyy" />
  <Column id=run />
</DataTable>

## Best each year

```sql efforts
select effort from motherduck.best_efforts group by effort order by min(effort_km)
```

<Dropdown data={efforts} name=effort value=effort defaultValue="5 km" title="Distance" />

```sql yearly
select
  year(activity_date)        as year,
  min(best_seconds) / 86400  as best_time,
  count(*)                   as runs,
  -- A tick step that gives about 5 ticks from zero to the slowest year's best.
  case
    when max(min(best_seconds)) over () <= 300  then 60
    when max(min(best_seconds)) over () <= 900  then 180
    when max(min(best_seconds)) over () <= 1800 then 300
    when max(min(best_seconds)) over () <= 3600 then 600
    when max(min(best_seconds)) over () <= 7200 then 1200
    else 1800
  end / 86400                as tick
from motherduck.best_efforts
where effort = '${inputs.effort.value}'
group by 1
order by 1
```

<BarChart data={yearly} x=year y=best_time xType=category yFmt="[<0.041666666][m]:ss;[h]:mm:ss" yAxisTitle="time" title="Fastest {inputs.effort.value} each year"
  echartsOptions={{ yAxis: { interval: yearly[0]?.tick } }} />

## Pace and heat

```sql heat
-- Steady 5-15 km runs only, so long runs and short intervals don't skew a band.
select
  floor(avg_feels_like_c / 5) * 5                                             as band_start,
  printf('%d to %d °C', (floor(avg_feels_like_c / 5) * 5)::int, (floor(avg_feels_like_c / 5) * 5 + 5)::int) as feels_like,
  median(case when '${inputs.unit}' = 'mi' then pace_min_per_mi else pace_min_per_km end) / 1440 as median_pace,
  median(avg_hr)                                                              as median_hr,
  count(*)                                                                    as runs
from motherduck.run_weather
where distance_km between 5 and 15
group by 1, 2
having count(*) >= 5
order by 1
```

Median pace of 5–15 km runs by the feels-like temperature while running (bands with at least 5 runs).
Pace is minutes and seconds per {inputs.unit}, so higher is slower. The axes don't start at zero: the differences are small.

<LineChart data={heat} x=feels_like y=median_pace sort=false markers=true yScale=true yFmt="[m]:ss" yAxisTitle={`min/${inputs.unit}`} title="Median pace by feels-like temperature"
  echartsOptions={{ yAxis: { interval: 15 / 86400 } }} />
<LineChart data={heat} x=feels_like y=median_hr sort=false markers=true yScale=true yFmt="0" yAxisTitle="bpm" title="Median heart rate by feels-like temperature" />

```sql runs_weather
select
  activity_date,
  avg_feels_like_c,
  case when '${inputs.unit}' = 'mi' then pace_min_per_mi else pace_min_per_km end / 1440 as pace
from motherduck.run_weather
where distance_km between 5 and 15 and pace_min_per_km < 8
```

<ScatterPlot data={runs_weather} x=avg_feels_like_c y=pace yFmt="[m]:ss" xAxisTitle="feels-like °C" yAxisTitle={`min/${inputs.unit}`} title="Every 5-15 km run"
  echartsOptions={{ yAxis: { interval: 30 / 86400 } }} />

## Splits

```sql recent_runs
select
  s.activity_id,
  strftime(any_value(s.activity_date), '%Y-%m-%d') || ' · ' || any_value(a.activity_name)
    || ' · ' || round(any_value(case when '${inputs.unit}' = 'mi' then a.distance_mi else a.distance_km end), 1)
    || ' ${inputs.unit}' as label,
  any_value(s.activity_date) as activity_date
from motherduck.km_splits s
join motherduck.activities a using (activity_id)
group by s.activity_id
order by activity_date desc, s.activity_id desc
limit 100
```

<Dropdown data={recent_runs} name=run value=activity_id label=label title="Run (latest 100)" />

```sql splits
-- One branch returns rows: the km splits or the mile splits, whichever unit is chosen.
with chosen as (
  select km as split, split_km as split_distance, split_seconds, pace_min_per_km as pace, gap_pace_min_per_km as gap_pace,
    avg_hr, elevation_gain_m, elevation_loss_m, avg_cadence_spm
  from motherduck.km_splits
  where '${inputs.unit}' = 'km' and activity_id = '${inputs.run.value}'
  union all
  select mile, split_mi, split_seconds, pace_min_per_mi, gap_pace_min_per_mi,
    avg_hr, elevation_gain_m, elevation_loss_m, avg_cadence_spm
  from motherduck.mile_splits
  where '${inputs.unit}' = 'mi' and activity_id = '${inputs.run.value}'
)
select
  split,
  pace / 1440      as pace,
  gap_pace / 1440  as grade_adjusted_pace,
  avg_hr,
  elevation_gain_m,
  elevation_loss_m,
  avg_cadence_spm,
  printf('%d:%02d', round(split_seconds / split_distance)::int // 60, round(split_seconds / split_distance)::int % 60) as pace_per_split
from chosen
order by split
```

<BarChart data={splits} x=split y={['pace', 'grade_adjusted_pace']} type=grouped xType=category yFmt="[m]:ss" xAxisTitle={inputs.unit} yAxisTitle={`min/${inputs.unit}`} title={`Pace per ${inputs.unit}`}
  echartsOptions={{ yAxis: { interval: 60 / 86400 } }} />
<LineChart data={splits} x=split y=avg_hr xType=category yScale=true xAxisTitle={inputs.unit} yAxisTitle="bpm" title={`Heart rate per ${inputs.unit}`} />

<DataTable data={splits} rows=all>
  <Column id=split title={inputs.unit} />
  <Column id=pace_per_split title={`Pace /${inputs.unit}`} align=right />
  <Column id=grade_adjusted_pace title="Grade-adjusted" fmt="[m]:ss" align=right />
  <Column id=avg_hr title="HR" fmt="0" />
  <Column id=elevation_gain_m title="Up (m)" fmt="0" />
  <Column id=elevation_loss_m title="Down (m)" fmt="0" />
  <Column id=avg_cadence_spm title="Cadence" fmt="0" />
</DataTable>

[Health →](/health) · [All activities →](/activities) · [Weight →](/weight) · [Data quality →](/data-quality)
