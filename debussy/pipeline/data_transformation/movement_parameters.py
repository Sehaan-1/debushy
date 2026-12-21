from dataclasses import dataclass

from debussy.core.config.composition import MovementParametersBase
from debussy.core.deprecation import deprecated


@dataclass(frozen=True)
class DbtParameters:
    """The parameters of the ``dbt`` command that runs the transformation.

    Only flags the ``dbt run`` command accepts reach it: ``models`` is the old
    name of ``select``, and ``data`` and ``schema`` fail when the pipeline
    loads (they were ``dbt test`` flags that dbt 1.0 removed).

    :param profiles_dir: If set, passed as the `--profiles-dir` argument to the `dbt` command
    :type profiles_dir: str
    :param target: If set, passed as the `--target` argument to the `dbt` command
    :type target: str
    :param dir: The directory to run the CLI in
    :type dir: str
    :param vars: If set, passed as the `--vars` argument to the `dbt` command
    :type vars: dict
    :param full_refresh: If `True`, will fully-refresh incremental models.
    :type full_refresh: bool
    :param models: The old name of `select`, accepted with a
        `DebussyDeprecationWarning` until Debussy 3.0 and translated to it.
    :type models: str
    :param warn_error: If `True`, treat warnings as errors.
    :type warn_error: bool
    :param exclude: If set, passed as the `--exclude` argument to the `dbt` command
    :type exclude: str
    :param select: If set, passed as the `--select` argument to the `dbt` command
    :type select: str
    :param dbt_bin: The `dbt` CLI. Defaults to `dbt`, so assumes it's on your `PATH`
    :type dbt_bin: str
    :param verbose: The operator will log verbosely to the Airflow logs
    :type verbose: bool
    :param data: Not supported: setting it fails when the pipeline loads. It
        passed `--data`, a `dbt test` flag that dbt 1.0 removed.
    :type data: bool
    :param schema: Not supported: setting it fails when the pipeline loads. It
        passed `--schema`, a `dbt test` flag that dbt 1.0 removed.
    :type schema: bool
    """

    dir: str
    profiles_dir: str | None = None
    target: str | None = None
    vars: dict | None = None
    models: str | None = None
    exclude: str | None = None
    select: str | None = None
    dbt_bin: str | None = "dbt"
    verbose: bool | None = True
    warn_error: bool | None = False
    full_refresh: bool | None = False
    data: bool | None = False
    schema: bool | None = False

    def __post_init__(self):
        for name in ("data", "schema"):
            if getattr(self, name):
                raise ValueError(
                    f"dbt_run_parameters.{name} is not supported: `data` and "
                    "`schema` were `dbt test` flags that dbt 1.0 removed, and "
                    "the command here is `dbt run`. Remove the key; select what "
                    "dbt runs with `select`."
                )
        if self.models is not None:
            if self.select is not None:
                raise ValueError(
                    "dbt_run_parameters: set select, not models and select: "
                    "models is its old name"
                )
            deprecated(
                "dbt_run_parameters.models is deprecated: rename it to select. "
                "It works until Debussy 3.0; `debussy migrate` rewrites it."
            )
            object.__setattr__(self, "select", self.models)
            object.__setattr__(self, "models", None)


@dataclass(frozen=True)
class DbtMovementParameters(MovementParametersBase):
    dbt_run_parameters: DbtParameters
