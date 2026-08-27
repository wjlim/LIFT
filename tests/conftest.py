"""Make the plugins/ directory importable in tests (mirrors Airflow's plugin path)."""
import os
import sys
from unittest import mock

_PLUGINS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "plugins")
if _PLUGINS not in sys.path:
    sys.path.insert(0, _PLUGINS)

# psycopg2 may be absent in lightweight test environments; mock it so module-level imports succeed.
try:
    import psycopg2
except ImportError:
    sys.modules['psycopg2'] = mock.MagicMock()
    sys.modules['psycopg2.extras'] = mock.MagicMock()
    sys.modules['psycopg2.extras'].Json = mock.MagicMock()
