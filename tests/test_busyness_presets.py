import unittest

from npu_pool.server import service


def _make_stats(*, valid_2h=720, ext_2h=0, w1=500.0, w1e=0.0, w2=2000.0, w2e=1000.0,
                w3_arr=4.0, w3_idle=1.0, valid=8640, ext=4320, ext_cards_2h=0, arrivals=40):
    return dict(
        w1=w1, w1e=w1e, w2=w2, w2e=w2e,
        w3_arr=w3_arr, w3_idle=w3_idle,
        valid=valid, ext=ext,
        valid_2h=valid_2h, ext_2h=ext_2h, ext_cards_2h=ext_cards_2h,
        arrivals=arrivals,
    )


class BusynessAndPresetsTests(unittest.TestCase):
    def test_preset_tiers_promoted_and_labeled(self):
        self.assertEqual(service.PRESET_NAMES, ("conservative", "moderate", "aggressive"))
        self.assertEqual(service.PRESET_LABELS, {
            "conservative": "保守",
            "moderate": "中等",
            "aggressive": "激进",
        })
        self.assertEqual(service.PRESET_DEFAULTS["moderate"], {
            "max_conflict_prob": 0.60,
            "busyness_at_short": 0.70,
            "busyness_at_long": 0.45,
        })
        aggr = service.PRESET_DEFAULTS["aggressive"]
        mod = service.PRESET_DEFAULTS["moderate"]
        self.assertGreater(aggr["max_conflict_prob"], mod["max_conflict_prob"])
        self.assertGreater(aggr["busyness_at_short"], mod["busyness_at_short"])
        self.assertGreater(aggr["busyness_at_long"], mod["busyness_at_long"])

    def test_recent_2h_has_60_percent_weight(self):
        idle_2h = _make_stats(valid_2h=7200, ext_2h=0)
        busy_2h = _make_stats(valid_2h=7200, ext_2h=7200)
        b_idle, d_idle = service.compute_busyness(idle_2h, idle_s=3600)
        b_busy, d_busy = service.compute_busyness(busy_2h, idle_s=3600)
        self.assertAlmostEqual(d_busy["r_2h"] - d_idle["r_2h"], 1.0, delta=0.01)
        self.assertAlmostEqual(b_busy - b_idle, 0.60, delta=0.01)
        # Idle for the full last 2h should stay well below 0.30 even with heavy 24h history.
        self.assertLess(b_idle, 0.30)
        # Fully busy in the last 2h should be clearly high.
        self.assertGreater(b_busy, 0.75)

    def test_aggressive_admits_where_moderate_defers(self):
        snapshot = {
            "eligible": ["h1"],
            "rows": {
                "h1": {
                    "arch": "A5",
                    "external_idle_s": 3600,
                    "busyness": 0.25,
                }
            },
        }
        risk = {"h1": {"probability": 0.79}}
        base_policy = {
            "min_external_idle_s": 180,
            "host_presets": {},
            "admission": dict(service.ADMISSION_DEFAULTS),
        }
        mod_res = service.evaluate_admission(
            snapshot, 45.0, risk=risk, policy=dict(base_policy, preset="moderate"), arch="A5"
        )
        aggr_res = service.evaluate_admission(
            snapshot, 45.0, risk=risk, policy=dict(base_policy, preset="aggressive"), arch="A5"
        )
        self.assertEqual(mod_res["admitted"], [])
        self.assertIn("h1", mod_res["deferred"])
        self.assertEqual(aggr_res["admitted"], ["h1"])
        self.assertEqual(aggr_res["deferred"], {})


if __name__ == "__main__":
    unittest.main()
