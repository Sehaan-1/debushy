"""Actian warehouse settings from an Airflow connection."""


def connection_settings(conn_id: str) -> dict | None:
    """Return connection fields and extras, or None if the lookup is unavailable."""
    try:
        from airflow.sdk import BaseHook
    except ImportError:
        return None
    try:
        conn = BaseHook.get_connection(conn_id)
    except Exception:
        return None
    values = {
        "host": conn.host,
        "port": conn.port,
        "user": conn.login,
        "password": conn.password,
        "database": conn.schema,
    }
    values = {k: v for k, v in values.items() if v not in (None, "")}
    for key, value in (conn.extra_dejson or {}).items():
        values.setdefault(key, value)
    return values
