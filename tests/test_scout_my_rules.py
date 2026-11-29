import unittest
from datetime import date

import numpy as np
import pandas as pd

from scout import carver_trend as ct
from scout import cross_asset as ca
from scout.trend_sleeve_live import targets
from scout.web import views


def overview(**over):
    base = {"filter": {"off": False, "month_end": date(2026, 10, 30), "close": 755.72, "mean": 725.56, "gap": 0.042, "since": date(2026, 4, 30)},
            "bar": 729.89, "spy": {"date": date(2026, 11, 27), "close": 728.32},
            "stops": [{"ticker": "SPY", "core": True, "price": 728.32, "stop": None, "to_stop": None, "hit": None},
                      {"ticker": "PBF", "core": False, "price": 57.46, "stop": 62.11, "to_stop": 0.081, "hit": "2026-11-19"}],
            "sleeve": {"asof": "2026-11-27", "total": 1.4, "cash": 0.0,
                       "rows": [{"代码": "UUP", "名称": "美元", "类别": "美元", "趋势强度": 12.0, "目标": 1.0, "不调仓区间": [0.9, 1.1]},
                                {"代码": "GLD", "名称": "黄金", "类别": "商品", "趋势强度": 8.0, "目标": 0.4, "不调仓区间": [0.36, 0.44]}]},
            "tiers": [{"tier": "可以直接参考", "title": "大盘过滤", "status": "你的决定", "evidence": "降回撤", "use": "核心仓"}]}
    base.update(over)
    return base


class PageTests(unittest.TestCase):
    def test_month_end_bar_and_triggered_stop(self):
        html = views.rules_page(overview(), date(2026, 11, 29))
        self.assertIn("不低于 <b>729.89</b>", html)
        self.assertIn("低于 0.2%", html)
        self.assertIn("2026-11-19 触发", html)
        self.assertIn("核心仓：看大盘过滤", html)

    def test_leverage_is_said_not_hidden(self):
        html = views.rules_page(overview(), date(2026, 11, 29))
        self.assertIn("合计 140%", html)
        self.assertIn("<td>100%</td><td>71%</td>", html)          # UUP as backtested, then scaled to 100 %
        self.assertIn("不是回测检验过的版本", html)

    def test_without_sleeve_or_filter(self):
        html = views.rules_page(overview(filter=None, sleeve=None), date(2026, 11, 29))
        self.assertIn("暂无状态", html)
        self.assertIn("还没有计算", html)


class SleeveTests(unittest.TestCase):
    def test_targets_use_only_data_up_to_the_day(self):
        rng = np.random.default_rng(3)
        idx = pd.bdate_range("2019-01-01", periods=900)
        px = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0.0003, 0.01, (900, len(ca.ASSETS))), axis=0), index=idx, columns=list(ca.ASSETS))
        rf = pd.Series(0.0001, index=idx)
        vol = ct.mixed_vol(px)
        fc = ct.forecasts(px, vol)
        elig = fc[ct.RULES[-1]].notna().sum(axis=1)
        first = int((elig.to_numpy() >= ct.MIN_ASSETS).argmax())
        rows = [i for i in ca.month_end_rows(idx) if i >= first]
        f = ct.combined(fc, rows, ct.allowed(fc, vol, rows, ct.COST), idx, list(px.columns)).clip(lower=0.0)
        full, _ = ct.positions(f, px, rf, vol, rows)
        cut = idx[idx <= "2022-03-16"][-1]                   # mid-month: the last month end's decision applies
        live = targets(px[px.index <= cut], rf[rf.index <= cut])
        self.assertLess(float((live["target"] - full.loc[cut]).abs().max()), 1e-9)
        self.assertTrue((live["forecast"].dropna() >= 0).all())


if __name__ == "__main__":
    unittest.main()
