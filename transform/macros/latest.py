"""Silver's dedupe rules. Bronze keeps every version of a row the sources ever sent (Garmin re-sends the last
few days on every load); the staging models keep the latest, as dlt's merge used to.

    SELECT * FROM bronze_garmin.sleep QUALIFY @latest_version(calendar_date)
    SELECT * FROM bronze_garmin.activity_samples QUALIFY @latest_load(activity_id)
"""

from sqlglot import exp
from sqlmesh import macro


@macro()
def latest_version(evaluator, *keys: exp.Expression) -> str:
    """The row from the latest load of each key. _landed_file breaks a tie within one load."""
    partition = ", ".join(k.sql(dialect=evaluator.dialect) for k in keys)
    return f"ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY _dlt_load_id DESC, _landed_file DESC) = 1"


@macro()
def latest_load(evaluator, *keys: exp.Expression) -> str:
    """Every row of the latest load of each key: for data replaced as a whole, like an activity's recording,
    where a later load may have fewer rows."""
    partition = ", ".join(k.sql(dialect=evaluator.dialect) for k in keys)
    return f"_dlt_load_id = MAX(_dlt_load_id) OVER (PARTITION BY {partition})"
