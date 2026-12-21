"""dbt operators for Airflow."""

import json
import os
import signal
import subprocess
from pathlib import Path

from airflow.sdk import BaseHook, BaseOperator
from airflow.sdk.exceptions import AirflowException
from yaml import safe_dump
from yaml_env_var_parser import load as yaml_load

from debussy.core.deprecation import deprecated


class DbtRunOperator(BaseOperator):
    """Run ``dbt run`` in a subprocess.

    Replaces the operator from the airflow-dbt package (unmaintained, does not
    run on Airflow 3), keeping its arguments, but builds only the flags the
    ``dbt run`` command accepts: ``models`` is the old name of ``select``
    (accepted with a deprecation warning until Debussy 3.0), and ``data`` and
    ``schema`` are refused while the DAG builds, with the reason. An invalid
    flag set fails here, while Airflow parses the DAG, instead of failing the
    task with dbt's "No such option".
    """

    ui_color = "#d6522a"
    template_fields = ("vars",)

    def __init__(
        self,
        profiles_dir=None,
        target=None,
        dir=".",
        vars=None,
        models=None,
        exclude=None,
        select=None,
        dbt_bin="dbt",
        verbose=True,
        warn_error=False,
        full_refresh=False,
        data=False,
        schema=False,
        output_encoding="utf-8",
        **kwargs,
    ):
        unsupported = [
            name for name, enabled in (("data", data), ("schema", schema)) if enabled
        ]
        if unsupported:
            names = " and ".join(unsupported)
            raise AirflowException(
                f"dbt.run: {names} cannot be passed to `dbt run`: they were "
                "`dbt test` flags that dbt 1.0 removed. Remove them; select "
                "what dbt runs with `select`."
            )
        if models is not None and select is not None:
            raise AirflowException(
                "dbt.run: set select, not models and select: models is its old name"
            )
        super().__init__(**kwargs)
        if models is not None:
            deprecated(
                "DbtRunOperator.models is deprecated: rename it to select. "
                "It works until Debussy 3.0."
            )
            select, models = models, None
        self.profiles_dir = profiles_dir
        self.target = target
        self.dir = dir
        self.vars = vars
        self.models = models
        self.exclude = exclude
        self.select = select
        self.dbt_bin = dbt_bin
        self.verbose = verbose
        self.warn_error = warn_error
        self.full_refresh = full_refresh
        self.data = data
        self.schema = schema
        self.output_encoding = output_encoding
        self._process = None

    def dbt_command(self, command="run"):
        cmd = [self.dbt_bin]
        if self.warn_error:
            cmd.append("--warn-error")
        cmd.append(command)
        options = [
            ("--profiles-dir", self.profiles_dir),
            ("--target", self.target),
            ("--vars", json.dumps(self.vars) if self.vars is not None else None),
            ("--exclude", self.exclude),
            ("--select", self.select),
        ]
        for flag, value in options:
            if value is not None:
                cmd.extend([flag, value])
        if self.full_refresh:
            cmd.append("--full-refresh")
        return cmd

    def execute(self, context):
        cmd = self.dbt_command()
        if self.verbose:
            self.log.info(" ".join(cmd))
        # The command is built from the operator's own arguments, without a shell.
        self._process = subprocess.Popen(  # noqa: S603
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            cwd=self.dir,
            close_fds=True,
            start_new_session=True,
        )
        for line in iter(self._process.stdout.readline, b""):
            self.log.info(line.decode(self.output_encoding).rstrip())
        self._process.wait()
        self.log.info("Command exited with return code %s", self._process.returncode)
        if self._process.returncode:
            raise AirflowException("dbt command failed")

    def on_kill(self):
        if self._process is not None:
            self.log.info("Sending SIGTERM signal to dbt command")
            os.killpg(os.getpgid(self._process.pid), signal.SIGTERM)


class DebussyDbtRunOperator(DbtRunOperator):
    file_name = Path("profiles.yml")
    # The folder is private to this user (see _private_directory).
    tmp_folder_template = "/tmp/{project_name}_dbt/"  # noqa: S108

    def __init__(
        self,
        project_name,
        connection_id,
        profiles_dir=None,
        target=None,
        **kwargs,
    ):
        self.project_name = project_name
        super().__init__(profiles_dir=profiles_dir, target=target, **kwargs)
        self._profiles_dir = Path(profiles_dir) if profiles_dir else None
        self.connection_id = connection_id
        self.base_path = Path(
            self.tmp_folder_template.format(project_name=self.project_name)
        )

    def shallow_stringfy_dict(self, dict_: dict):
        new_dict = {}
        for key, value in dict_.items():
            new_dict[key] = str(value)
        return new_dict

    def stringfy_context(self, context):
        new_dict = self.shallow_stringfy_dict(context)
        return new_dict

    def fill_bigquery_credentials(self, yaml_content: dict):
        if not self.connection_id:
            return

        for key, value in yaml_content.items():
            if key == "config":
                continue
            outputs: dict = value["outputs"]
            for target in outputs.values():
                if target["method"].lower() == "service-account-json":
                    conn = BaseHook.get_connection(self.connection_id)
                    # Google provider 10+ stores the key without the prefix.
                    keyfile_extra = conn.extra_dejson.get(
                        "keyfile_dict"
                    ) or conn.extra_dejson.get(
                        "extra__google_cloud_platform__keyfile_dict"
                    )
                    target["keyfile_json"] = json.loads(keyfile_extra)

    def read_profiles_file(self, path: Path):
        with open(path) as handle:
            content = yaml_load(handle)
        return content

    def _private_directory(self, path: Path) -> None:
        """Create ``path`` so that only this user can open it.

        The profiles file holds credentials, and the path is predictable and
        in a shared folder, so a directory that is a link or belongs to
        another user is refused.
        """
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        if path.is_symlink() or path.lstat().st_uid != os.getuid():
            raise AirflowException(
                f"{path} is not a directory of this user: remove it, or set "
                "tmp_folder_template to another folder"
            )
        path.chmod(0o700)

    def create_profiles_file(self, path: Path, content: dict):
        self._private_directory(path.parent)
        # 0600, also for a file an earlier version left with the default mode.
        descriptor = os.open(
            path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600
        )
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "w") as handle:
            safe_dump(content, handle)

    def update_profiles(self):
        origin_file_path = self._profiles_dir / self.file_name
        destination_file_path = self.base_path / self.file_name
        content = self.read_profiles_file(origin_file_path)
        self.fill_bigquery_credentials(content)
        self.create_profiles_file(destination_file_path, content)
        self.profiles_dir = str(self.base_path)

    def config_dbt_path_env_vars(self):
        """The precedence order is: CLI flag > env var > dbt_project.yml."""
        log_path = self.base_path / "logs"
        target_path = self.base_path / "target"
        packages_path = self.base_path / "dbt_packages"
        os.environ["DBT_LOG_PATH"] = str(log_path)
        os.environ["DBT_TARGET_PATH"] = str(target_path)
        # FIXME: this env var is not working and there is no doc on dbt on how to set this besides dbt_project.yaml
        # so this is not done automatic and this env var should be read on dbt_project.yaml
        os.environ["DBT_PACKAGES_INSTALL_PATH"] = str(packages_path)

    def execute(self, context):
        if self._profiles_dir:
            self.update_profiles()
        self.config_dbt_path_env_vars()
        new_context = self.stringfy_context(context)
        if self.vars is None:
            self.vars = new_context
        else:
            self.vars.update(new_context)
        try:
            super().execute(context)
        finally:
            if self._profiles_dir:
                # The copy holds credentials: do not leave it behind.
                (self.base_path / self.file_name).unlink(missing_ok=True)
