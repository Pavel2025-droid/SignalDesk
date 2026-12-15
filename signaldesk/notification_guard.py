"""Independent notification pauses; they never grant a financial decision."""
from __future__ import annotations

import math
from pathlib import Path


class NotificationGuard:
    def __init__(self, root, *, manual_reader=None, outcome_reader=None):
        self.root = Path(root).resolve()
        self.manual_reader = manual_reader
        self.outcome_reader = outcome_reader

    def manual(self, now):
        try:
            reader = self.manual_reader
            if reader is None:
                from .telegram_control import read_manual_pause
                reader = read_manual_pause
            value = reader(self.root, now=now)
            if not isinstance(value, dict) or type(value.get('paused')) is not bool:
                raise ValueError('Invalid manual pause')
            return value
        except (OSError, ValueError, TypeError, KeyError, ImportError, OverflowError, AttributeError):
            return dict(paused=True, reason_codes=['NOTIFICATION_CONTROL_UNAVAILABLE'])

    def evaluate(self, source_path, assets, now):
        """Return an explicit verdict per asset, including observation-only alerts."""
        assets = tuple(dict.fromkeys(assets))
        try:
            valid_now = type(now) in (int, float) and math.isfinite(now) and now > 0
        except (OverflowError, ValueError, TypeError):
            valid_now = False
        if not valid_now:
            return {a: dict(eligible=False, reason_codes=['NOTIFICATION_CLOCK_INVALID']) for a in assets}
        path = Path(source_path).resolve()
        if path.name.casefold() != 'analysis.sqlite3':
            return {a: dict(eligible=False, reason_codes=['NOTIFICATION_SOURCE_NOT_AUDITED']) for a in assets}
        manual = self.manual(now)
        if manual['paused']:
            return {a: dict(eligible=False, reason_codes=['NOTIFICATIONS_MANUALLY_PAUSED']) for a in assets}
        from .signal_receipts import RULE_VERSION
        result = {}
        for asset in assets:
            try:
                reader = self.outcome_reader
                if reader is None:
                    from .telegram_analytics import read_guard
                    reader = read_guard
                value = reader(path.parent,
                    now=now, asset=asset, model_version=RULE_VERSION)
                if not isinstance(value, dict) or type(value.get('eligible')) is not bool:
                    raise ValueError('Invalid outcome guard')
                reasons = value.get('reason_codes')
                if not isinstance(reasons, list) or not all(isinstance(v, str) for v in reasons):
                    raise ValueError('Invalid outcome reasons')
                result[asset] = value
            except (OSError, ValueError, TypeError, KeyError, ImportError, OverflowError, AttributeError):
                result[asset] = dict(eligible=False, reason_codes=['DELIVERED_ANALYTICS_UNAVAILABLE'])
        return result
