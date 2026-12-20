"""Bounded autonomous shadow training; never an order or live-model executor.

The source ledger is opened only by learning_data in read-only mode. State,
immutable candidates and diagnostic replays live in a separate learning folder.
Future replay means a frozen model applied to later verified observations; it
is explicitly not proof of timely signal publication or broker execution.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
import uuid

from . import learning_data, learning_model, shadow_quality
from .atomic_status import atomic_json
from .instance import InstanceLock
from .night_report import _atomic_write

MODE = 'SHADOW_LEARNING'
RETRAIN_NEW_RESULTS = 100
RETRAIN_SECONDS = 900
MAX_SAMPLES = 10000
CYCLE_INTERVAL = 60
MAX_CYCLE_SECONDS = 60
STATUS = 'status.json'
STOP = 'stop.request'


class _Cancelled(RuntimeError):
    pass


class _Budget:
    def __init__(self, stop, seconds, *, monotonic=None):
        self.stop = Path(stop)
        self.clock = monotonic or time.monotonic
        self.started = self.clock()
        self.deadline = self.started + seconds
        self.reason = None
        self.next_stop_poll = self.started

    def cancelled(self, *, force=False):
        if self.reason is None:
            now = self.clock()
            if force or now >= self.next_stop_poll:
                self.next_stop_poll = now + .05
                if self.stop.exists():
                    self.reason = 'LEARNING_STOP_REQUESTED'
                    return True
                now = self.clock()
            if now >= self.deadline:
                self.reason = 'LEARNING_CYCLE_BUDGET_EXCEEDED'
        return self.reason is not None

    def check(self, *, force=False):
        if self.cancelled(force=force):
            raise _Cancelled(self.reason)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _ensure_worker_schema(db):
    db.executescript('''
        CREATE TABLE IF NOT EXISTS learning_worker_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS learning_shadow_replays(
            model_id TEXT NOT NULL,source_key TEXT NOT NULL,prediction_id INTEGER NOT NULL,
            created REAL NOT NULL,probability REAL NOT NULL,y INTEGER NOT NULL,
            payout REAL NOT NULL,selected INTEGER NOT NULL,unit_return REAL NOT NULL,scored_at REAL NOT NULL,
            PRIMARY KEY(model_id,source_key,prediction_id));
        CREATE INDEX IF NOT EXISTS learning_shadow_replay_model ON learning_shadow_replays(model_id,created);
    ''')
    db.commit()


def _meta(db):
    return {key: json.loads(value) for key, value in db.execute('SELECT key,value FROM learning_worker_meta')}


def _save_meta(db, values):
    with db:
        db.executemany('INSERT OR REPLACE INTO learning_worker_meta VALUES (?,?)',
                       [(key, json.dumps(value, allow_nan=False, sort_keys=True)) for key, value in values.items()])


def _model_path(folder, model_id):
    if not isinstance(model_id, str) or re.fullmatch(r'[A-Za-z0-9_-]{1,128}', model_id) is None:
        raise ValueError('MODEL_ARTIFACT_ID_INVALID')
    return folder / 'models' / (model_id + '.json')


def _load_artifact(folder, model_id, expected_sha):
    path = _model_path(folder, model_id)
    content = path.read_bytes()
    if len(content) > 2_000_000 or hashlib.sha256(content).hexdigest() != expected_sha:
        raise ValueError('MODEL_ARTIFACT_INTEGRITY')
    artifact = json.loads(content)
    model = artifact.get('model')
    if not isinstance(model, dict) or model.get('candidate_id') != model_id:
        raise ValueError('MODEL_ARTIFACT_INTEGRITY')
    barrier = artifact.get('prospective_not_before')
    if not _finite(barrier) or barrier <= model.get('created_at', float('inf')):
        raise ValueError('MODEL_REGISTRATION_BARRIER_INVALID')
    learning_model.predict(model, [0.0] * (len(learning_model.FEATURE_NAMES) - 1) + [1.0])
    return artifact


def _publish_artifact(folder, artifact):
    """Publish an immutable complete artifact without replacing an old name."""
    path = _model_path(folder, artifact['model']['candidate_id'])
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.parent / ('.candidate-' + uuid.uuid4().hex + '.tmp')
    try:
        atomic_json(temporary, artifact)
        expected = temporary.read_bytes()
        try:
            os.link(temporary, path)  # Atomic no-overwrite publication, on Windows/Unix.
        except FileExistsError:
            if path.read_bytes() != expected:
                raise ValueError('MODEL_ARTIFACT_IMMUTABLE_CONFLICT') from None
        return hashlib.sha256(expected).hexdigest()
    finally:
        temporary.unlink(missing_ok=True)


def _replay_later_observations(db, artifact, samples, now, check):
    """Evaluate frozen models only on records formed after their registration.

    Labels are already known when this replay runs. Feature inputs remain causal
    and cannot include the label. This is not a delivered live forecast record.
    """
    model = artifact['model']
    trained_at = model['created_at']
    registered = artifact.get('prospective_not_before')
    if (not _finite(trained_at) or not _finite(registered) or registered <= trained_at):
        raise ValueError('MODEL_REGISTRATION_INVALID')
    model_id = model['candidate_id']
    threshold = model.get('config', {}).get('selection_threshold', .65)
    if not _finite(threshold) or not 0 < threshold < 1:
        raise ValueError('MODEL_THRESHOLD_INVALID')
    pending = {}
    for sample in samples:
        check()
        if sample['source_key'] != model['source_key'] or not registered < sample['created']:
            continue
        if sample['due'] + 5 > now:
            continue
        if (type(sample['id']) is not int or sample['id'] <= 0 or sample['id'] in pending
                or type(sample['y']) is not int or sample['y'] not in (0, 1)
                or not _finite(sample['payout']) or not 0 < sample['payout'] <= 100):
            raise ValueError('INVALID_VERIFIED_REPLAY_SAMPLE')
        pending[sample['id']] = sample
    # Look up exact keys, not a high-water mark. Late IDs and gaps in a
    # previous window must still be scored. Stay below SQLite's variable limit.
    ids = list(pending)
    for offset in range(0, len(ids), 400):
        check()
        chunk = ids[offset:offset+400]
        sql = ('SELECT prediction_id,created,y,payout FROM learning_shadow_replays '
               'WHERE model_id=? AND source_key=? AND prediction_id IN ('
               + ','.join('?' for _ in chunk) + ')')
        for pid, formed, y, payout in db.execute(sql, (model_id, model['source_key'], *chunk)):
            sample = pending.pop(pid)
            if (formed, y, payout) != (sample['created'], sample['y'], sample['payout']):
                raise ValueError('REPLAY_SAMPLE_CHANGED')
    rows = []
    for sample in pending.values():
        check()
        probability = learning_model.predict(model, sample['x'])
        selected = probability >= threshold
        unit = sample['payout'] / 100 if sample['y'] else -1.0
        rows.append((model_id, sample['source_key'], sample['id'], sample['created'], probability,
                     sample['y'], sample['payout'], int(selected), unit, now))
    if rows:
        with db:
            db.executemany('INSERT INTO learning_shadow_replays VALUES (?,?,?,?,?,?,?,?,?,?)', rows)
            check()
    count, wins, returns, selected, selected_wins, selected_returns = db.execute('''
        SELECT COUNT(*),COALESCE(SUM(y),0),SUM(unit_return),COALESCE(SUM(selected),0),
          COALESCE(SUM(CASE WHEN selected=1 THEN y ELSE 0 END),0),
          SUM(CASE WHEN selected=1 THEN unit_return END)
        FROM learning_shadow_replays WHERE model_id=?''', (model_id,)).fetchone()
    return dict(model_id=model_id, registered_at=registered, training_asof=trained_at,
                prospective_not_before=registered,
                registration_scope='conservative_not_before_barrier_not_exact_publication_timestamp',
                n=count, wins=wins, newly_scored=len(rows),
                unit_ev=returns / count if count else None, selected_n=selected,
                selected_wins=selected_wins, selected_unit_ev=selected_returns / selected if selected else None,
                evaluation_kind='causal_replay_of_forecasts_after_model_registration_not_live_signal_delivery',
                timely_prediction_delivery=False, eligible_for_live=False,
                reason_codes=['PROSPECTIVE_REPLAY_IS_NOT_EXECUTION_PROOF', 'LIVE_PROMOTION_NOT_IMPLEMENTED'])


def _paired_replay(db, reference, candidate, now, check):
    """Compare probability errors only on the exact same later observations."""
    first, current = reference['model'], candidate['model']
    if first['source_key'] != current['source_key']:
        raise ValueError('PAIR_SOURCE_MISMATCH')
    start = max(reference['prospective_not_before'], candidate['prospective_not_before'])
    check()
    total, n, wins, candidate_error, reference_error = db.execute('''
        SELECT COUNT(*), COUNT(r.prediction_id), SUM(r.y),
               AVG(CASE WHEN r.prediction_id IS NOT NULL THEN
                   (c.probability-c.y)*(c.probability-c.y) END),
               AVG((r.probability-r.y)*(r.probability-r.y))
          FROM learning_shadow_replays c
          LEFT JOIN learning_shadow_replays r ON r.model_id=? AND r.source_key=c.source_key
               AND r.prediction_id=c.prediction_id AND r.created=c.created AND r.y=c.y AND r.payout=c.payout
         WHERE c.model_id=? AND c.source_key=? AND c.created>? AND c.created<=?
        ''', (first['candidate_id'], current['candidate_id'], current['source_key'], start, now-65)).fetchone()
    check()
    return dict(reference_id=first['candidate_id'], candidate_id=current['candidate_id'],
                after=start, n=n, unmatched=total-n, wins=wins or 0, losses=n-(wins or 0),
                candidate_brier=candidate_error, reference_brier=reference_error,
                brier_delta=candidate_error-reference_error if n else None,
                evaluation_kind='paired_later_replay_not_live_delivery', eligible_for_live=False)


def render_report(status):
    lines = ['# Автоматическое обучение SignalDesk', '',
             'Режим: **SHADOW_LEARNING**. Модель обучается отдельно от действующей стратегии.',
             'Торговые заявки: **0**. Автоматический допуск новой модели в торговлю: **выключен**.', '',
             'Состояние: ' + status['state'] + '.',
             'Причины: ' + ', '.join(status.get('reason_codes', [])) + '.',
             'Время: ' + status['at_utc'] + '.', '']
    collection = status.get('collection', {})
    if collection:
        lines += ['Проверенных WIN/LOSS в отдельном наборе: ' + str(collection.get('total_valid', 0)) + '.',
                  'Обработано за проход: ' + str(collection.get('processed', 0)) + '.',
                  'Причины исключений: ' + json.dumps(collection.get('excluded', {}), ensure_ascii=False) + '.',
                  'Это ограниченная выборка обучения; полного аудита архива этим отчётом не производится.', '']
        if collection.get('withheld_valid'):
            lines += [f"Ожидают завершения группы прогнозов за один момент времени — {collection['withheld_valid']}.", '']
    if status.get('candidate_id'):
        lines += ['Текущий кандидат: `' + status['candidate_id'] + '`.',
                  'Новых подтверждённых исходов после обучения: ' + str(status.get('new_verified_since_fit', 0)) + '.',
                  'Повторное обучение: не менее 100 новых WIN/LOSS и не чаще одного раза в 15 минут.', '']
    if status.get('holdout') is not None:
        exposure=status['holdout'].get('temporal_exposure',{})
        if exposure:
            lines += [f"Временной охват проверки: {exposure.get('rows')} строк, "
                      f"{exposure.get('joint_minutes')} разных минут, {exposure.get('joint_utc_hours')} UTC-часов, "
                      f"{exposure.get('joint_utc_days')} UTC-дней.",
                      'Это наблюдаемые временные группы, не число независимых сделок. '
                      'Эффективный размер выборки и доверительный интервал здесь не оценены.', '']
        lines += ['Хронологическая проверка истории (диагностика, не новый forward-эксперимент):',
                  '```json', json.dumps(status['holdout'], ensure_ascii=False, indent=2, allow_nan=False), '```', '']
    lines += shadow_quality.lines(status.get('comparison_holdout'), '### Хронологическая проверка')
    lines += shadow_quality.lines(status.get('comparison_later'), '### Данные после регистрации, пересчёт по известным исходам')
    lines += shadow_quality.lines(status.get('previous_comparison'), '### Предыдущая версия перед сменой модели')
    if status.get('prospective_replay'):
        lines += ['Зафиксированная модель на более поздних наблюдениях (пересчёт после получения исхода, не доставка сигнала):',
                  '```json', json.dumps(status['prospective_replay'], ensure_ascii=False, indent=2, allow_nan=False), '```', '']
    for field, title in (('paired_replay', 'Текущая модель'), ('outgoing_paired_replay', 'Предыдущая модель')):
        pair = status.get(field)
        if not pair:
            continue
        lines += [f"### {title} и первая модель на одинаковых прогнозах", '',
                  f"Общих исходов — {pair['n']}. Без совпадения — {pair['unmatched']}."]
        if pair['n']:
            lines += [f"Ошибка Брайера у сравниваемой модели {pair['candidate_brier']:.6f}, "
                      f"у первой {pair['reference_brier']:.6f}. Меньшая ошибка лучше."]
        else:
            lines += ['Общих исходов пока нет. Сравнение отложено.']
        lines += ['Учитываются только наблюдения после регистрации обеих моделей. Допуск в торговлю выключен.', '']
    lines += ['Действующая SMA3/10, её регистрация, прежние исходы и ставки не изменяются.',
              'Выигрыши и проигрыши учитываются вместе. Неизвестные/неподтверждённые исходы не становятся метками обучения.']
    return '\n'.join(lines) + '\n'


def _base_status(now):
    return dict(mode=MODE, enabled=True, state='collecting', running=True, pid=os.getpid(),
                at_utc=datetime.fromtimestamp(now, timezone.utc).isoformat(), evaluated_at=now,
                orders=0, trading_enabled=False, promotion_allowed=False, model_live=False,
                source_read_only=True, reason_codes=[], candidate_id=None,
                learner_scope='meta_probability_of_base_SMA_forecast_WIN_not_new_trade_direction')


def _publish_status(folder, status):
    atomic_json(folder / STATUS, status)
    _atomic_write(folder / 'report.md', render_report(status))


def run_cycle(folder, *, now=None, budget_seconds=30, batch_size=128):
    now = time.time() if now is None else now
    if not _finite(now) or now <= 0:
        raise ValueError('A positive finite evaluation time is required')
    if not _finite(budget_seconds) or not 0 < budget_seconds <= MAX_CYCLE_SECONDS:
        raise ValueError('Cycle budget must be positive and at most sixty seconds')
    if type(batch_size) is not int or not 1 <= batch_size <= 512:
        raise ValueError('Batch size must be an integer in 1..512')
    folder = Path(folder).resolve()
    state_folder = folder / 'learning'
    state_folder.mkdir(parents=True, exist_ok=True)
    status = _base_status(now)
    status.update(budget_seconds=budget_seconds, batch_size=batch_size)
    lock = InstanceLock(state_folder / 'cycle.lock')
    if not lock.acquire():
        return dict(status, state='busy', reason_codes=['LEARNING_CYCLE_ALREADY_RUNNING'])
    budget = _Budget(state_folder / STOP, budget_seconds)
    db = None
    try:
        budget.check()
        db = sqlite3.connect(state_folder / 'learning.sqlite3', timeout=1)
        learning_data.ensure_schema(db)
        _ensure_worker_schema(db)
        db.set_progress_handler(lambda: int(budget.cancelled()), 1000)
        meta = _meta(db)
        current = None
        if meta.get('candidate_id'):
            current = _load_artifact(state_folder, meta['candidate_id'], meta['artifact_sha256'])
            status.update(candidate_id=meta['candidate_id'], last_fit_at=meta['last_fit_at'],
                          successful_fits=meta.get('successful_fits', 0),
                          comparison_holdout=current.get('comparison_holdout'),
                          previous_comparison=meta.get('previous_comparison'), holdout=current.get('holdout'))
        _publish_status(state_folder, status)
        collection = learning_data.collect(folder / 'analysis.sqlite3', db, now,
                                          batch_size=batch_size, check=budget.check)
        status['collection'] = collection
        budget.check()
        samples = learning_data.load_samples(db, max_samples=MAX_SAMPLES, before=collection.get('incomplete_created'))
        total_valid = collection['total_valid']
        complete = total_valid - collection.get('withheld_valid', 0)
        previous_count = meta.get('last_fit_total_valid', 0)
        if total_valid < previous_count or not 0 <= complete <= total_valid:
            raise ValueError('LEARNING_DATASET_REGRESSED')
        # A previous build may already have counted a currently incomplete group.
        new_valid = max(0, complete - previous_count)
        status.update(training_window_samples=len(samples), complete_verified=complete, new_verified_since_fit=new_valid)
        reference = None
        replays = []
        if current is not None:
            if current['model']['source_key'] != collection['source_key']:
                raise ValueError('LEARNING_MODEL_SOURCE_MISMATCH')
            if (meta['reference_model_id'] == meta['candidate_id'] and
                    meta['reference_artifact_sha256'] != meta['artifact_sha256']):
                raise ValueError('MODEL_ARTIFACT_INTEGRITY')
            reference = (current if meta['reference_model_id'] == meta['candidate_id']
                         else _load_artifact(state_folder, meta['reference_model_id'], meta['reference_artifact_sha256']))
            if reference['model']['source_key'] != collection['source_key']:
                raise ValueError('LEARNING_REFERENCE_SOURCE_MISMATCH')
            if isinstance(meta.get('last_paired_replay'), dict):
                status['outgoing_paired_replay'] = meta['last_paired_replay']
            replays.append(_replay_later_observations(db, reference, samples, now, budget.check))
            if reference is not current:
                # Settle the outgoing model BEFORE switching the pointer. The
                # cohort that triggers retraining used to be lost for this model.
                replays.append(_replay_later_observations(db, current, samples, now, budget.check))
                status['paired_replay'] = _paired_replay(db, reference, current, now, budget.check)
        if current is not None and 'comparison_fit' in current:
            status['comparison_later'] = shadow_quality.replay(current, samples, now, budget.check)
        should_train = current is None or (new_valid >= RETRAIN_NEW_RESULTS and now - meta['last_fit_at'] >= RETRAIN_SECONDS)
        if should_train:
            budget.check()
            trained = learning_model.train(samples, now, check=budget.check, compare=True)
            budget.check(force=True)
            if trained['state'] == 'trained':
                model = trained['model']
                if model.get('source_key') != collection['source_key']:
                    raise ValueError('LEARNING_MODEL_SOURCE_MISMATCH')
                learning_model.predict(model, [0.0] * (len(learning_model.FEATURE_NAMES) - 1) + [1.0])
                # The model's training-asof is the beginning of this cycle.
                # It must never be treated as its publication/registration
                # instant. A conservative future barrier covers the full cycle
                # budget plus five seconds and is immutable with the artifact.
                trained['prospective_not_before'] = max(now, time.time()) + budget_seconds + 5
                trained['registration_barrier_method'] = 'publication_preparation_wall_or_asof_plus_cycle_budget_plus_5s_v1'
                digest = _publish_artifact(state_folder, trained)
                budget.check()
                if time.time() >= trained['prospective_not_before']:
                    raise ValueError('MODEL_PUBLICATION_EXCEEDED_REGISTRATION_BARRIER')
                values = dict(candidate_id=model['candidate_id'], artifact_sha256=digest,
                              last_fit_at=now, last_fit_total_valid=complete,
                              successful_fits=meta.get('successful_fits', 0) + 1)
                if 'reference_model_id' not in meta:
                    values.update(reference_model_id=model['candidate_id'], reference_artifact_sha256=digest)
                if 'paired_replay' in status:
                    values['last_paired_replay'] = status['paired_replay']
                if 'comparison_later' in status:
                    values['previous_comparison'] = status['comparison_later']
                next_replays = replays[:1] + [_replay_later_observations(db, trained, samples, now, budget.check)]
                next_pair = _paired_replay(db, reference, trained, now, budget.check) if reference is not None else None
                budget.check(force=True)
                if time.time() >= trained['prospective_not_before']:
                    raise ValueError('MODEL_PUBLICATION_EXCEEDED_REGISTRATION_BARRIER')
                _save_meta(db, values)
                meta.update(values)
                current = trained
                if 'paired_replay' in status:
                    status['outgoing_paired_replay'] = status.pop('paired_replay')
                replays = next_replays
                if next_pair is not None:
                    status['paired_replay'] = next_pair
                status.update(state='trained', candidate_id=model['candidate_id'], last_fit_at=now,
                              new_verified_since_fit=0, holdout=trained.get('holdout'),
                              comparison_holdout=trained.get('comparison_holdout'),
                              previous_comparison=meta.get('previous_comparison'),
                              comparison_later=shadow_quality.replay(trained, [], now, budget.check),
                              prospective_not_before=trained['prospective_not_before'])
                status['reason_codes'] = trained.get('reason_codes', [])
            else:
                status.update(state='waiting', reason_codes=trained.get('reason_codes', ['INSUFFICIENT_VERIFIED_RESULTS']))
                if current is None:
                    status['training_counts'] = trained.get('counts', {})
        else:
            status.update(state='collecting', reason_codes=['WAITING_FOR_RETRAIN_INTERVAL_OR_100_NEW_VERIFIED_RESULTS'])
        budget.check()
        if current is not None:
            status['prospective_replay'] = replays
            status['reference_model_id'] = meta['reference_model_id']
        status['successful_fits'] = meta.get('successful_fits', 0)
    except (_Cancelled, sqlite3.Error, OSError, ValueError, KeyError, TypeError):
        if db is not None:
            db.set_progress_handler(None, 0)
            db.rollback()
        reason = budget.reason or 'LEARNING_SOURCE_OR_ARTIFACT_UNAVAILABLE'
        status.update(state='stopped' if reason == 'LEARNING_STOP_REQUESTED' else 'unavailable',
                      running=reason != 'LEARNING_STOP_REQUESTED', reason_codes=[reason])
    finally:
        if db is not None:
            db.set_progress_handler(None, 0)
            db.close()
        status['elapsed_seconds'] = max(0.0, budget.clock() - budget.started)
        try:
            _publish_status(state_folder, status)
        finally:
            lock.close()
    return status


def _next_batch(requested, last):
    # A previous collection may have committed just before training ran out of
    # time. Free time for that fit, without moving the cursor past a single ID.
    if (last and last.get('state')=='unavailable'
            and last.get('reason_codes')==['LEARNING_CYCLE_BUDGET_EXCEEDED']):
        return min(requested,64)
    return requested


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder', type=Path, required=True)
    parser.add_argument('--deadline', type=float, help='Unix UTC deadline, at most twelve hours ahead')
    parser.add_argument('--budget-seconds', type=float, default=30)
    parser.add_argument('--batch-size', type=int, default=128)
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args(argv)
    started = time.time()
    deadline = started + 43200 if args.deadline is None else args.deadline
    if not _finite(deadline) or not started < deadline <= started + 43200:
        parser.error('Deadline must be finite and at most twelve hours ahead')
    if not _finite(args.budget_seconds) or not 0 < args.budget_seconds <= MAX_CYCLE_SECONDS:
        parser.error('Cycle budget must be positive and at most sixty seconds')
    if not 1 <= args.batch_size <= 512:
        parser.error('Batch size must be in 1..512')
    folder = args.folder.resolve()
    state_folder = folder / 'learning'
    state_folder.mkdir(parents=True, exist_ok=True)
    lock = InstanceLock(state_folder / 'worker.lock')
    if not lock.acquire():
        return 3
    stop = state_folder / STOP
    end = time.monotonic() + (deadline - started)
    latest = None
    next_frames = 0.0
    try:
        while not stop.exists() and time.monotonic() < end:
            latest = run_cycle(folder, budget_seconds=args.budget_seconds,
                               batch_size=_next_batch(args.batch_size,latest))
            if args.once:
                return 0 if latest['state'] != 'unavailable' else 1
            pause_until = min(end, time.monotonic() + CYCLE_INTERVAL)
            from . import candle_learning
            if (time.monotonic()>=next_frames
                    and not stop.exists() and end-time.monotonic()>candle_learning.BUDGET_SECONDS+1):
                # This job has a separate budget, uses the inter-cycle pause only
                # and must never invalidate a successfully published primary model.
                next_frames = time.monotonic() + candle_learning.POLL_INTERVAL
                try:
                    candle_learning.refresh(folder)
                except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, ArithmeticError, RuntimeError) as exc:
                    print(f"Candle report refresh failed: {type(exc).__name__}", file=sys.stderr, flush=True)
                    next_frames = time.monotonic() + 180
            while not stop.exists() and time.monotonic() < pause_until:
                time.sleep(max(0.0, min(.2, pause_until - time.monotonic())))
        if latest is None:
            latest = _base_status(time.time())
        latest.update(state='stopped' if stop.exists() else 'finished', running=False,
                      at_utc=datetime.now(timezone.utc).isoformat())
        _publish_status(state_folder, latest)
        return 0
    finally:
        lock.close()


if __name__ == '__main__':
    sys.exit(main())
