# ---------------------------------------------------------------------------
# webserver_config.py — FAB Auth Manager configuration
# Ref: https://airflow.apache.org/docs/apache-airflow-providers-fab/stable/
#      auth-manager/webserver-authentication.html
# ---------------------------------------------------------------------------
from flask_appbuilder.const import AUTH_DB

# Password-based authentication (default)
AUTH_TYPE = AUTH_DB

# Disable self-registration; admins create accounts via CLI
AUTH_USER_REGISTRATION = False

# Sync FAB roles on every login so DAG-level access_control changes take effect
AUTH_ROLES_SYNC_AT_LOGIN = True
