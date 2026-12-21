"""The dbt action: run a dbt project.

``dbt.run``
    Run ``dbt run`` for the project in ``dir`` (``profiles_dir``, ``target``),
    with the warehouse connection ``connection_id``. ``select``, ``exclude``,
    ``vars``, ``full_refresh``, ``warn_error``, ``verbose`` and ``dbt_bin``
    are passed to dbt; ``project_name`` names the run in the logs. Only flags
    the ``dbt run`` command accepts are built: ``models`` is the old name of
    ``select`` (a warning until 3.0), and ``data`` and ``schema`` are refused
    when the pipeline loads.

Only the Airflow orchestrator implements it so far.
"""

RUN = "dbt.run"

#: Every dbt action.
ACTIONS = (RUN,)
