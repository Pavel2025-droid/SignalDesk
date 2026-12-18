"""Deterministic supervised shadow model of a frozen SMA forecast's WIN label.

This module issues no forecasts or orders, changes no source labels or SMA
parameters, and never grants deployment. A historical chronological holdout is
diagnostic; a newly fitted artifact still needs prospective forward replay.
"""
from __future__ import annotations

from collections import Counter
import hashlib
import json
import math


ALGORITHM_VERSION = 'shadow_sma_meta_logistic_v1'
FEATURE_NAMES = (
    'signed_gap_bps', 'signed_last_return_bps', 'signed_momentum5_bps',
    'volatility_bps', 'efficiency', 'direction',
)
FIXED_CONFIG = {
    'max_samples': 10000,
    'minimum_samples': 500,
    'minimum_train': 200,
    'minimum_train_each_class': 20,
    'minimum_test': 100,
    'train_joint_timestamp_fraction': .7,
    'purge_receipt_seconds': 5,
    'epochs': 100,
    'learning_rate': .15,
    'l2': .01,
    'standardized_clip': 5.0,
    'selection_threshold': .65,
}
MODEL_FIELDS = (
    'algorithm_version', 'label', 'source_key', 'feature_names', 'config',
    'created_at', 'training_asof', 'training_max_due', 'train_end_created',
    'test_start_created', 'train_fingerprint', 'test_fingerprint',
    'means', 'scales', 'weights', 'intercept', 'train_win_rate',
)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                    ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def _features(values):
    if not isinstance(values, (list, tuple)) or len(values) != len(FEATURE_NAMES):
        raise ValueError('Six causal features are required')
    if any(not _finite(v) or abs(v) > 100000000 for v in values):
        raise ValueError('Finite, bounded numeric features required')
    if values[3] < 0 or not 0 <= values[4] <= 1 or values[5] not in (-1, 1):
        raise ValueError('Invalid volatility, efficiency or direction feature')
    return list(values)


def _samples(samples, now, check):
    rows, seen, sources = [], set(), set()
    for raw in samples:
        check()
        if not isinstance(raw, dict):
            raise ValueError('Sample must be a mapping')
        if type(raw.get('id')) is not int or raw['id'] <= 0 or raw['id'] in seen:
            raise ValueError('Unique positive source sample IDs required')
        source = raw.get('source_key')
        asset = raw.get('asset')
        if not isinstance(source, str) or not source or len(source) > 200:
            raise ValueError('Known source identity required')
        if not isinstance(asset, str) or not asset or len(asset) > 64:
            raise ValueError('Known asset identity required')
        if (not _finite(raw.get('created')) or not _finite(raw.get('due'))
                or raw['created'] < 0 or abs(raw['due'] - raw['created'] - 60) > 1e-6
                or raw['due'] + FIXED_CONFIG['purge_receipt_seconds'] > now):
            raise ValueError('Mature, finite, sixty-second source horizon required')
        if type(raw.get('y')) is not int or raw['y'] not in (0, 1):
            raise ValueError('Verified WIN/LOSS labels only; no TIE or missing-label substitution')
        if not _finite(raw.get('payout')) or not 0 < raw['payout'] <= 100:
            raise ValueError('Known payout in percent (0,100] required')
        row = dict(id=raw['id'], asset=asset, source_key=source,
                   created=raw['created'], due=raw['due'], x=_features(raw.get('x')),
                   y=raw['y'], payout=raw['payout'])
        if 'evidence_hash' in raw:
            value = raw['evidence_hash']
            if (not isinstance(value, str) or len(value) != 64
                    or any(c not in '0123456789abcdef' for c in value)):
                raise ValueError('Invalid evidence fingerprint')
            row['evidence_hash'] = value
        seen.add(row['id'])
        sources.add(source)
        rows.append(row)
    if len(sources) > 1:
        raise ValueError('A training cohort must belong to one source identity')
    return sorted(rows, key=lambda row: (row['created'], row['asset'], row['id']))


def _standardize(x, means, scales):
    limit = FIXED_CONFIG['standardized_clip']
    return [max(-limit, min(limit, (v - mean) / scale))
            for v, mean, scale in zip(x, means, scales)]


def _sigmoid(score):
    if score >= 0:
        return 1 / (1 + math.exp(-score))
    value = math.exp(score)
    return value / (1 + value)


def _probability(weights, intercept, features):
    return _sigmoid(intercept + math.fsum(a * b for a, b in zip(weights, features)))


def _validate_model(model):
    if not isinstance(model, dict) or any(name not in model for name in MODEL_FIELDS):
        raise ValueError('Complete frozen shadow model required')
    if (model['algorithm_version'] != ALGORITHM_VERSION or model['label'] != 'WIN_of_frozen_SMA_forecast'
            or model['feature_names'] != list(FEATURE_NAMES) or model['config'] != FIXED_CONFIG):
        raise ValueError('Unsupported shadow model/schema/configuration')
    for name in ('means', 'scales', 'weights'):
        values = model[name]
        if not isinstance(values, list) or len(values) != len(FEATURE_NAMES) or any(not _finite(v) for v in values):
            raise ValueError('Finite model coefficients required')
    if (any(v <= 0 for v in model['scales']) or not _finite(model['intercept'])
            or not isinstance(model['source_key'], str) or not model['source_key']):
        raise ValueError('Invalid model scales, intercept or source')
    if any(not _finite(model[name]) for name in (
            'created_at', 'training_asof', 'training_max_due', 'train_end_created',
            'test_start_created', 'train_win_rate')):
        raise ValueError('Finite training metadata required')
    if (not 0 <= model['train_win_rate'] <= 1
            or model['created_at'] < 0 or model['train_end_created'] < 0
            or abs(model['training_max_due'] - model['train_end_created'] - 60) > 1e-6
            or model['training_max_due'] + FIXED_CONFIG['purge_receipt_seconds'] >= model['test_start_created']
            or model['test_start_created'] + 65 > model['training_asof']
            or model['training_asof'] != model['created_at']):
        raise ValueError('Training chronology or class prior is invalid')
    for name in ('train_fingerprint', 'test_fingerprint'):
        value = model[name]
        if not isinstance(value, str) or len(value) != 64 or any(c not in '0123456789abcdef' for c in value):
            raise ValueError('Known cohort fingerprints required')
    payload = {name: model[name] for name in MODEL_FIELDS}
    digest = _digest(payload)
    if model.get('model_hash') != digest or model.get('candidate_id') != ALGORITHM_VERSION + '_' + digest[:20]:
        raise ValueError('Shadow model fingerprint mismatch')


def predict(model, x):
    """Probability of the *base forecast's* WIN, never a deployment command."""
    _validate_model(model)
    values = _standardize(_features(x), model['means'], model['scales'])
    return _probability(model['weights'], model['intercept'], values)


def _returns(rows):
    values = [row['payout'] / 100 if row['y'] else -1.0 for row in rows]
    n = len(rows)
    return dict(n=n, wins=sum(row['y'] for row in rows), losses=sum(not row['y'] for row in rows),
                unit_ev=math.fsum(values) / n if n else None,
                sum_unit_returns=math.fsum(values),
                payout_scope='actual_recorded_payout_per_forecast',
                account_profit=False)


def _temporal_exposure(rows):
    """Observed clock groups describe concentration, not independent samples."""
    minutes=Counter(int(row['created']//60) for row in rows)
    return dict(rows=len(rows),joint_minutes=len(minutes),
                joint_utc_hours=len({m//60 for m in minutes}),
                joint_utc_days=len({m//1440 for m in minutes}),
                first_created=min((r['created'] for r in rows),default=None),
                last_created=max((r['created'] for r in rows),default=None),
                max_rows_per_minute=max(minutes.values(),default=0),
                largest_minute_row_fraction=max(minutes.values())/len(rows) if rows else None,
                independence_assumed=False,effective_sample_size=None)


def _metrics(model, rows, check):
    probabilities = []
    for index, row in enumerate(rows):
        if index % 128 == 0:
            check()
        x = _standardize(row['x'], model['means'], model['scales'])
        probabilities.append(_probability(model['weights'], model['intercept'], x))
    n, baseline = len(rows), model['train_win_rate']
    clip = lambda p: max(1e-12, min(1 - 1e-12, p))
    loss = lambda p, y: -y * math.log(clip(p)) - (1 - y) * math.log(1 - clip(p))
    selected = [row for row, p in zip(rows, probabilities) if p >= FIXED_CONFIG['selection_threshold']]
    days = Counter(int(row['created'] // 86400) for row in rows)
    grouped={}
    for index,(row,p) in enumerate(zip(rows,probabilities)):
        if index%128==0:check()
        hour=int(row['created']//3600)
        block=grouped.setdefault(hour,dict(n=0,minutes=set(),brier_sum=0.,baseline_brier_sum=0.,selected=[]))
        block['n']+=1;block['minutes'].add(int(row['created']//60))
        block['brier_sum']+=(p-row['y'])**2
        block['baseline_brier_sum']+=(baseline-row['y'])**2
        if p>=FIXED_CONFIG['selection_threshold']:block['selected'].append(row)
    # Fixed UTC-hour windows are descriptive and chronological. Display the most
    # recent 48, never the best-performing ones. Full-sample totals stay above.
    blocks=[]
    for hour in sorted(grouped)[-48:]:
        block=grouped[hour]
        blocks.append(dict(utc_hour_start=hour*3600,n=block['n'],joint_minutes=len(block['minutes']),
                           brier=block['brier_sum']/block['n'],
                           baseline_brier=block['baseline_brier_sum']/block['n'],
                           selected=_returns(block['selected'])))
    return dict(n=n, wins=sum(row['y'] for row in rows), losses=sum(not row['y'] for row in rows),
                brier=math.fsum((p - row['y']) ** 2 for row, p in zip(rows, probabilities)) / n,
                log_loss=math.fsum(loss(p, row['y']) for row, p in zip(rows, probabilities)) / n,
                constant_train_rate=baseline,
                baseline_brier=math.fsum((baseline - row['y']) ** 2 for row in rows) / n,
                baseline_log_loss=math.fsum(loss(baseline, row['y']) for row in rows) / n,
                selection_threshold=FIXED_CONFIG['selection_threshold'], selected=_returns(selected),
                unfiltered=_returns(rows), selection_coverage=len(selected) / n,
                joint_utc_day_blocks=len(days),
                temporal_exposure=_temporal_exposure(rows),chronological_utc_hour_blocks=blocks,
                hour_blocks_truncated=len(grouped)>48,
                block_scope='fixed_UTC_hours_not_independent_trials_no_parameter_selection',
                evaluation_kind='historical_chronological_holdout_not_genuine_prospective_OOS',
                confidence_interval=None,
                confidence_scope='no_independent_trade_or_day_block_profitability_claim')


def _fit_coefficients(training, check, epochs):
    """Fit all location, scale and logistic parameters on this group alone."""
    size = len(training)
    means = [math.fsum(row['x'][i] for row in training) / size for i in range(len(FEATURE_NAMES))]
    scales = [math.sqrt(math.fsum((row['x'][i] - means[i]) ** 2 for row in training) / size)
              for i in range(len(FEATURE_NAMES))]
    scales = [scale if scale > 1e-12 else 1.0 for scale in scales]
    xs = [_standardize(row['x'], means, scales) for row in training]
    ys = [row['y'] for row in training]
    prior = sum(ys) / size
    weights = [0.0] * len(FEATURE_NAMES)
    intercept = math.log(prior / (1 - prior))
    for _ in range(epochs):
        check()
        gradient = [0.0] * len(weights)
        bias = 0.0
        for index, (x, y) in enumerate(zip(xs, ys)):
            if index % 128 == 0:
                check()
            error = _probability(weights, intercept, x) - y
            bias += error
            for column, value in enumerate(x):
                gradient[column] += error * value
        intercept -= FIXED_CONFIG['learning_rate'] * bias / size
        weights = [weight - FIXED_CONFIG['learning_rate'] * (grad / size + FIXED_CONFIG['l2'] * weight)
                   for weight, grad in zip(weights, gradient)]
    check()
    return means, scales, weights, intercept, prior


def train(samples, now, *, check=lambda: None, compare=False):
    """Fit only the chronological training slice; holdout never tunes parameters.

    Every retained joint timestamp belongs to one side. Training outcomes must
    have settled strictly before the first holdout timestamp. The callback can
    cancel extraction, optimization and scoring without producing an artifact.
    """
    if not _finite(now) or now < 0:
        raise ValueError('Finite nonnegative training time required')
    check()
    rows = _samples(samples, now, check)
    original_count = len(rows)
    if len(rows) > FIXED_CONFIG['max_samples']:
        first = len(rows) - FIXED_CONFIG['max_samples']
        boundary = rows[first]['created']
        # Do not keep an arbitrary subset of a cross-asset timestamp cluster.
        partial = rows[first - 1]['created'] == boundary
        rows = [row for row in rows[first:] if not partial or row['created'] > boundary]
    counts = dict(received=original_count, window=len(rows), outside_window=original_count - len(rows),
                  train=0, test=0, purged_horizon=0,
                  window_scope='most_recent_complete_joint_timestamp_groups_up_to_10000')
    result = dict(state='waiting', mode='SHADOW_LEARNING', model=None, counts=counts,
                  eligible_for_live=False, trading_enabled=False,
                  reason_codes=[], validation_kind='historical_holdout_only')
    if len(rows) < FIXED_CONFIG['minimum_samples']:
        result['reason_codes'] = ['INSUFFICIENT_VERIFIED_WIN_LOSS_SAMPLES']
        return result
    stamps = sorted({row['created'] for row in rows})
    if len(stamps) < 2:
        result['reason_codes'] = ['INSUFFICIENT_JOINT_TIME_GROUPS']
        return result
    split = min(len(stamps) - 1, max(1, int(len(stamps) * FIXED_CONFIG['train_joint_timestamp_fraction'])))
    test_start = stamps[split]
    training = [row for row in rows if row['created'] < test_start
                and row['due'] + FIXED_CONFIG['purge_receipt_seconds'] < test_start]
    testing = [row for row in rows if row['created'] >= test_start]
    counts.update(train=len(training), test=len(testing),
                  purged_horizon=len(rows) - len(training) - len(testing),
                  train_classes=dict(sorted(Counter(row['y'] for row in training).items())),
                  test_classes=dict(sorted(Counter(row['y'] for row in testing).items())))
    counts.update(train_exposure=_temporal_exposure(training),test_exposure=_temporal_exposure(testing))
    reasons = []
    if len(training) < FIXED_CONFIG['minimum_train']:
        reasons.append('INSUFFICIENT_TRAINING_SAMPLES_AFTER_PURGE')
    if any(sum(row['y'] == label for row in training) < FIXED_CONFIG['minimum_train_each_class'] for label in (0, 1)):
        reasons.append('INSUFFICIENT_BOTH_TRAINING_CLASSES')
    if len(testing) < FIXED_CONFIG['minimum_test']:
        reasons.append('INSUFFICIENT_HOLDOUT_SAMPLES')
    if {row['y'] for row in testing} != {0, 1}:
        reasons.append('INSUFFICIENT_BOTH_HOLDOUT_CLASSES')
    if reasons:
        result['reason_codes'] = reasons
        return result
    means, scales, weights, intercept, prior = _fit_coefficients(training, check, FIXED_CONFIG['epochs'])
    model = dict(algorithm_version=ALGORITHM_VERSION, label='WIN_of_frozen_SMA_forecast',
                 source_key=rows[0]['source_key'], feature_names=list(FEATURE_NAMES),
                 config=dict(FIXED_CONFIG), created_at=now, training_asof=now,
                 training_max_due=max(row['due'] for row in training),
                 train_end_created=max(row['created'] for row in training), test_start_created=test_start,
                 train_fingerprint=_digest(training), test_fingerprint=_digest(testing),
                 means=means, scales=scales, weights=weights, intercept=intercept, train_win_rate=prior)
    digest = _digest(model)
    model.update(model_hash=digest, candidate_id=ALGORITHM_VERSION + '_' + digest[:20])
    _validate_model(model)
    result.update(state='trained', model=model, holdout=_metrics(model, testing, check),
                  reason_codes=['PROSPECTIVE_FORWARD_REPLAY_REQUIRED'],
                  training=dict(n=len(training), epochs=FIXED_CONFIG['epochs'],
                                brier_fit=_metrics(model, training, check)['brier']))
    if compare:
        # Extra research outputs are siblings of the frozen logistic model.
        # Its schema, coefficients, threshold and prediction function do not change.
        from . import shadow_quality
        comparison = shadow_quality.fit(training, model, check)
        result['comparison_fit'] = comparison
        result['comparison_holdout'] = shadow_quality.evaluate(model, comparison, testing, check)
    check()
    return result
