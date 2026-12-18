"""Paired, diagnostic probability models. No access to the execution path."""
from __future__ import annotations

from collections import defaultdict
import math

from . import learning_model as lm
from . import shadow_forward

VERSION = 'shadow_venue_regime_pair_v1'
MODELS = ('constant', 'logistic', 'regime', 'pair')
# Fixed before testing. Weights are equivalent counts, not score thresholds.
CONFIG = dict(venue_weight=200, regime_weight=100, pair_weight=60,
              low_efficiency=.25, high_efficiency=.60, high_volatility_quantile=.9,
              minimum_volatility_history=20)


def _venue(asset):
    return 'otc' if asset.lower().endswith('_otc') else 'regular'


def _regime(row, bounds):
    asset = row['asset']
    vol, efficiency = row['x'][3:5]
    # Compare volatility only with the instrument's own training history.
    if asset in bounds and vol > bounds[asset]:
        return 'volatile'
    if efficiency >= CONFIG['high_efficiency']:
        return 'trend'
    if efficiency <= CONFIG['low_efficiency']:
        return 'range'
    return 'mixed'


def _key(row, bounds):
    mode = _regime(row, bounds)
    market = _venue(row['asset'])
    return market, market + '/' + mode, mode + '/' + row['asset']


def fit(training, model, check):
    """Freeze three levels of regularised class frequencies on TRAIN only."""
    if not training or lm._digest(training) != model['train_fingerprint']:
        raise ValueError('SHADOW_COMPARISON_COHORT')
    histories = defaultdict(list)
    for i, row in enumerate(training):
        if i % 128 == 0:
            check()
        if (row['due'] + lm.FIXED_CONFIG['purge_receipt_seconds'] >= model['test_start_created']
                or row['source_key'] != model['source_key']):
            raise ValueError('SHADOW_COMPARISON_LEAKAGE')
        histories[row['asset']].append(row['x'][3])
    limits = {asset: sorted(values)[math.ceil(len(values)*CONFIG['high_volatility_quantile'])-1]
              for asset, values in histories.items() if len(values) >= CONFIG['minimum_volatility_history']}
    counts = [defaultdict(lambda: [0, 0]) for _ in range(3)]
    for i, row in enumerate(training):
        if i % 128 == 0:
            check()
        for level, key in zip(counts, _key(row, limits), strict=True):
            group = level[key]
            group[0] += row['y']
            group[1] += 1
    return dict(version=VERSION, config=dict(CONFIG), candidate_id=model['candidate_id'],
                train_fingerprint=model['train_fingerprint'], volatility=limits,
                counts=[dict(level) for level in counts], eligible_for_live=False,
                specialists=shadow_forward.fit(training, check))


def _probabilities(model, frozen, row):
    x = lm._standardize(row['x'], model['means'], model['scales'])
    logistic = lm._probability(model['weights'], model['intercept'], x)
    prior = model['train_win_rate']
    values = [prior, logistic]
    keys = _key(row, frozen['volatility'])
    weights = (CONFIG['venue_weight'], CONFIG['regime_weight'], CONFIG['pair_weight'])
    for level, key, weight in zip(frozen['counts'], keys, weights, strict=True):
        wins, n = level.get(key, (0, 0))
        prior = (wins + weight * prior) / (n + weight)
        values.append(prior)
    return (values[0], values[1], values[3], values[4])


def _totals():
    return [0, 0, [0.0]*4, [0.0]*4, [0]*4, [0.0]*4]


def _summary(t):
    n, wins, squared, logs, selected, returns = t
    outcomes = {}
    for i, name in enumerate(MODELS):
        outcomes[name] = dict(brier=squared[i]/n if n else None, log_loss=logs[i]/n if n else None,
                              selected_n=selected[i],
                              selected_unit_ev=returns[i]/selected[i] if selected[i] else None)
    return dict(n=n, wins=wins, losses=n-wins, models=outcomes)


def evaluate(model, frozen, rows, check, *, after=None):
    """Evaluate every variant on the same mature records, including abstentions."""
    if (frozen.get('version') != VERSION or frozen.get('config') != CONFIG
            or frozen.get('candidate_id') != model['candidate_id']
            or frozen.get('train_fingerprint') != model['train_fingerprint']):
        raise ValueError('SHADOW_COMPARISON_IDENTITY')
    if after is None:
        if lm._digest(rows) != model['test_fingerprint']:
            raise ValueError('SHADOW_COMPARISON_HOLDOUT')
    elif not lm._finite(after) or after <= model['created_at']:
        raise ValueError('SHADOW_COMPARISON_REGISTRATION')
    threshold = model['config']['selection_threshold']
    overall = _totals()
    groups = {key: defaultdict(_totals) for key in ('market', 'regime', 'asset')}
    minutes = set()
    for i, row in enumerate(rows):
        if i % 128 == 0:
            check()
        if (row['source_key'] != model['source_key'] or row['created'] < model['test_start_created']
                or (after is not None and row['created'] <= after)):
            raise ValueError('SHADOW_COMPARISON_OUTSIDE_WINDOW')
        probabilities = _probabilities(model, frozen, row)
        minutes.add(int(row['created']//60))
        y = row['y']
        ret = row['payout']/100 if y else -1
        asset = row['asset']
        targets = (overall, groups['market'][_venue(asset)], groups['asset'][asset],
                   groups['regime'][_regime(row, frozen['volatility'])])
        for bucket in targets:
            bucket[0] += 1
            bucket[1] += y
        for j, p in enumerate(probabilities):
            error = (p-y)**2
            loss = -math.log(max(1e-12, p if y else 1-p))
            for bucket in targets:
                bucket[2][j] += error
                bucket[3][j] += loss
                if p >= threshold:
                    bucket[4][j] += 1
                    bucket[5][j] += ret
    # Show the most frequently observed assets, never the most profitable.
    report = _summary(overall)
    for name, items in groups.items():
        ordered = sorted(items, key=lambda a: (-items[a][0], a))
        report[name] = {k: _summary(items[k]) for k in ordered[:20]}
    report.update(version=VERSION, candidate_id=model['candidate_id'], selection_threshold=threshold,
                  asset_count=len(groups['asset']), minutes=len(minutes), after=after,
                  kind='later_verified_replay' if after is not None else 'historical_holdout',
                  scope='complete_recent_verifiable_WIN_LOSS_only', account_profit=False,
                  eligible_for_live=False, trading_enabled=False, timely_delivery=False)
    return report


def replay(artifact, samples, now, check):
    """Bounded replay within the worker's most recent complete training window."""
    after = artifact['prospective_not_before']
    rows = [r for r in samples if r['created'] > after and r['due'] + 5 <= now]
    valid = lm._samples(rows, now, check)
    return evaluate(artifact['model'], artifact['comparison_fit'], valid, check, after=after)


def lines(report, title):
    if not report:
        return []
    text = [title, f"Наблюдений {report['n']}, разных минут {report['minutes']}."]
    if not report['n']:
        return text + ['Ожидаем проверенные исходы после регистрации модели.']
    text += ['', '| Оценка | Brier | Log loss | Отобрано |', '|---|---:|---:|---:|']
    for name, label in zip(MODELS, ('Частота на обучении', 'Логистическая', 'Рынок и режим', 'Пара и режим'), strict=True):
        row = report['models'][name]
        text.append(f"| {label} | {row['brier']:.6f} | {row['log_loss']:.6f} | {row['selected_n']} |")
    text += ['', 'Меньше ошибка — точнее оценка вероятности. Порог отбора сохранён. '
             'Исходы одной минуты могут быть связаны. Автоматический выбор победителя отключён.', '']
    return text
