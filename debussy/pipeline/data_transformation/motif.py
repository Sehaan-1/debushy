from debussy.core.contracts.actions import dbt
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase
from debussy.pipeline.data_transformation.movement_parameters import (
    DbtParameters,
)


class DbtRunMotif(MotifBase):
    group_tasks = False

    def __init__(self, dbt_run_parameters: DbtParameters, movement_name, name=None):
        self.dbt_run_parameters = dbt_run_parameters
        self.movement_name = movement_name
        super().__init__(name=name)

    def setup(self): ...

    def tasks(self):
        parameters = self.dbt_run_parameters
        return [
            TaskSpec(
                name="dbt_run",
                action=dbt.RUN,
                params={
                    "project_name": self.movement_name,
                    "connection_id": self.config.environment.warehouse_connection_id,
                    "dir": parameters.dir,
                    "profiles_dir": parameters.profiles_dir,
                    "target": parameters.target,
                    "vars": parameters.vars,
                    "select": parameters.select,
                    "exclude": parameters.exclude,
                    "dbt_bin": parameters.dbt_bin,
                    "verbose": parameters.verbose,
                    "warn_error": parameters.warn_error,
                    "full_refresh": parameters.full_refresh,
                },
                templated={"vars", "select", "exclude"},
            )
        ]
