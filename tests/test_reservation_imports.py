"""Verify both late-bound scheduler callbacks without contacting devices."""
import os
import tempfile
from unittest import TestCase
from unittest.mock import patch


class ReservationImports(TestCase):
    def test_forecast_and_launch(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, NPU_POOL_STATE_DIR=td):
            from npu_pool.server import queue, core, service, risk
            with patch.object(risk, "forecast",return_value={"fixture": 1}) as estimate:
                snapshot={"generation": 7,"rows": {}}
                self.assertEqual(service.forecast_conflicts(snapshot,12)[1],{"fixture": 1})
                estimate.assert_called_once()
            with patch.object(core,"remote",return_value=0) as remote:
                manager=object.__new__(queue.ReservationManager)
                manager.runner=None
                self.assertEqual(manager._run("mock",{},None,None),0)
                remote.assert_called_once_with("mock","run",{},live=True,log=None,cancel_event=None)
