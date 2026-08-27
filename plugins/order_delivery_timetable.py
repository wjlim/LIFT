"""
Timetable for order_delivery_triggerer: no schedule, custom run_id = order_id_YYYY-MM-DD.
See: https://airflow.apache.org/docs/apache-airflow/stable/howto/timetable.html#changing-generated-run-id
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.base import DataInterval
from airflow.timetables.simple import NullTimetable
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    from pendulum import DateTime


class OrderDeliveryTimetable(NullTimetable):
    """
    Trigger-only timetable (no automatic schedule) that generates run_id as order_id_YYYY-MM-DD.
    When conf contains order_id (e.g. from TriggerDagRunOperator or manual trigger), run_id has no
    scheduled_/manual_ prefix.
    """

    def generate_run_id(
        self,
        *,
        run_type: DagRunType,
        run_after: DateTime,
        data_interval: DataInterval | None,
        **extra: Any,
    ) -> str:
        conf = extra.get("conf") or {}
        order_id = (conf.get("order_id") or "").strip()
        if order_id:
            return f"{order_id}_{run_after.format('YYYY-MM-DD')}"
        return super().generate_run_id(
            run_type=run_type,
            run_after=run_after,
            data_interval=data_interval,
            **extra,
        )


class OrderDeliveryTimetablePlugin(AirflowPlugin):
    name = "order_delivery_timetable_plugin"
    timetables = [OrderDeliveryTimetable]
