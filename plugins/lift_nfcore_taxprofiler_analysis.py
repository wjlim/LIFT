"""LIFT module: run the offline-staged nf-core/taxprofiler pipeline on the HPC.

Logical name : lift.nf-core.taxprofiler.analysis   (file is import-safe snake_case)
Run options  : plugins/nf-core_configs/taxprofiler.yaml   (kaiju disabled — too resource-heavy)
Results      : /data/shared/Analysis/Project/{order_id}/lift_results/

All run/submit/monitor logic lives in lift_nfcore_common. The flex_seq DAG branches into this
pipeline via lift_nfcore_common.build_nfcore_branch; this module is the standalone entry point.
"""
from __future__ import annotations

import lift_nfcore_common as nfc

PIPELINE = "taxprofiler"


def build_chain(dag):
    """Wire the taxprofiler nf-core chain into `dag`; returns the task dict."""
    return nfc.build_standalone_chain(dag, PIPELINE)
