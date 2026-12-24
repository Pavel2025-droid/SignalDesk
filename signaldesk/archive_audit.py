"""Resumable read-only accounting of every forecast in one research database.

Frozen ID membership and quote-as-of are durable. Stored states are observed at
each batch's read snapshot, not reconstructed historical database snapshots.
Classification, stored labels, duplicates and strict replay are separate facts.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import time

from .atomic_status import atomic_json
from .instance import InstanceLock
from .label_coverage import NATURAL_FIELDS, classify_reason, inspect_database
from .model_validation import MODEL, MODEL_VERSION, PARAMETERS_HASH, REPLAY_RULE_VERSION, number
from .atomic_files import atomic_write_text as _atomic_write


VERSION = 'resumable_forecast_archive_audit_v1'
MAX_BATCH = 512
MAX_QUOTES_PER_ASSET_BATCH = 40000
CYCLE_INTERVAL = 5
FIELDS = ('id', 'asset', 'model', 'created', 'due', 'entry_ts', 'entry', 'direction',
          'status', 'outcome', 'exit', 'model_version', 'runtime_run_id')
SCRATCH_SCHEMA = '''
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,due REAL,
 entry_ts REAL,entry REAL,direction TEXT,status TEXT,outcome TEXT,exit REAL,model_version TEXT,runtime_run_id TEXT);
CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
'''
SCHEMA = '''
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS occurrences(
 prediction_id INTEGER PRIMARY KEY,key_id TEXT NOT NULL,is_duplicate INTEGER NOT NULL,
 first_prediction_id INTEGER NOT NULL,primary_reason TEXT NOT NULL,underlying_reason TEXT NOT NULL,
 verification_reason TEXT NOT NULL,subreason TEXT NOT NULL,registration_state TEXT NOT NULL,
 stored_status TEXT,stored_outcome TEXT,stored_exit_json TEXT,model_version TEXT,runtime_run_id TEXT,
 independent_verified INTEGER NOT NULL,verified_outcome TEXT,price_label_verified INTEGER NOT NULL,
 observed_at REAL NOT NULL,quote_asof REAL NOT NULL,raw_sha256 TEXT NOT NULL,evidence_json TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS occurrence_key ON occurrences(key_id);
CREATE TABLE IF NOT EXISTS forecast_keys(
 key_id TEXT PRIMARY KEY,first_prediction_id INTEGER NOT NULL,occurrences INTEGER NOT NULL,
 first_state_hash TEXT NOT NULL,copy_conflicts INTEGER NOT NULL,
 any_verified INTEGER NOT NULL,verified_outcome TEXT,verified_conflict INTEGER NOT NULL);
'''


class _Cancelled(RuntimeError):
    pass


class _Budget:
    def __init__(self, stop, seconds):
        self.started = time.monotonic()
        self.deadline = self.started + seconds
        self.stop, self.reason = stop, None

    def cancelled(self):
        if self.reason is None:
            if self.stop.exists():
                self.reason = 'ARCHIVE_STOP_REQUESTED'
            elif time.monotonic() >= self.deadline:
                self.reason = 'ARCHIVE_BATCH_BUDGET_EXCEEDED'
        return self.reason is not None

    def check(self):
        if self.cancelled():
            raise _Cancelled(self.reason)


def _safe(value):
    if isinstance(value, float) and not math.isfinite(value):
        return {'nonfinite': repr(value)}
    if isinstance(value, bytes):
        return {'bytes_hex': value.hex()}
    if isinstance(value, dict):
        return {str(k): _safe(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_safe(v) for v in value]
    return value


def _packed(value):
    return json.dumps(_safe(value), sort_keys=True, ensure_ascii=False,
                      separators=(',', ':'), allow_nan=False)


def _hash(value):
    return hashlib.sha256(_packed(value).encode('utf-8')).hexdigest()


def _key_id(row):
    values = [float(row[k]) if number(row[k]) is not None else row[k] for k in NATURAL_FIELDS]
    return _hash(values)


def _anchor(row, kind=None):
    kind = kind or ('closed' if row['status'] == 'CLOSED' else 'formation')
    fields = FIELDS if kind == 'closed' else FIELDS[:8] + ('model_version', 'runtime_run_id')
    return kind + ':' + _hash({key: row.get(key) for key in fields})


def _source_schema(db):
    columns = {r[1] for r in db.execute('PRAGMA table_info(predictions)')}
    required = set(FIELDS) - {'exit', 'model_version', 'runtime_run_id'}
    if not required <= columns:
        raise ValueError('ARCHIVE_PREDICTION_SCHEMA_UNSUPPORTED')
    ids = next((r for r in db.execute('PRAGMA table_info(predictions)') if r[1] == 'id'), None)
    if ids is None or ids[2].upper() != 'INTEGER' or ids[5] != 1:
        raise ValueError('ARCHIVE_POSITIVE_INTEGER_PRIMARY_KEY_REQUIRED')
    quote_columns = {r[1] for r in db.execute('PRAGMA table_info(quotes)')}
    if not {'asset', 'ts', 'price', 'kind', 'received'} <= quote_columns:
        raise ValueError('ARCHIVE_QUOTE_SCHEMA_UNSUPPORTED')
    select = ','.join(name if name in columns else 'NULL AS ' + name for name in FIELDS)
    # Column identity is stable across legitimate additive indexes.
    return select, _hash(dict(predictions=sorted(columns), quotes=sorted(quote_columns)))


def _registration(row):
    if row['model'] != MODEL:
        return 'unsupported_model'
    if row.get('model_version') == MODEL_VERSION:
        return 'current_version_recorded_not_by_itself_a_registration_proof'
    return 'legacy_or_other_version_not_mixed_with_current_model_validation'


def _early_reason(row, asof):
    if any(number(row.get(k)) is None for k in ('created', 'due', 'entry_ts', 'entry')):
        return 'INVALID_NUMERIC'
    if row['created'] < 0 or abs(row['due'] - row['created'] - 60) > 1e-6:
        return 'INVALID_HORIZON'
    if row['created'] > asof + 5:
        return 'CREATION_AFTER_QUOTE_ASOF'
    if row['due'] > asof:
        return 'NOT_YET_DUE'
    if row['model'] != MODEL:
        return 'UNSUPPORTED_MODEL'
    if not isinstance(row['asset'], str) or not row['asset'] or len(row['asset']) > 64:
        return 'INVALID_ASSET_KEY'
    if row['status'] != 'CLOSED':
        return 'NOT_CLOSED'
    return None


def _classify(source, rows, asof, check):
    """One capped quote load per asset/batch, followed by the unchanged scorer."""
    output, grouped = {}, defaultdict(list)
    for row in rows:
        check()
        early = _early_reason(row, asof)
        if early:
            output[row['id']] = dict(reason=early, evidence={})
        else:
            grouped[row['asset']].append(row)
    for asset, items in grouped.items():
        check()
        first = int(min(r['created'] for r in items) // 60) * 60 - 600
        last = max(r['due'] for r in items) + 5
        raw = source.execute('SELECT asset,ts,price,kind,received FROM quotes '
                             'WHERE asset=? AND ts>=? AND ts<=? ORDER BY ts LIMIT ?',
                             (asset, first, last, MAX_QUOTES_PER_ASSET_BATCH + 1)).fetchall()
        check()
        if len(raw) > MAX_QUOTES_PER_ASSET_BATCH:
            if len(items) > 1:
                # A broad batch interval must not make otherwise bounded
                # individual forecasts permanently uncheckable.
                del raw
                middle = len(items) // 2
                output.update(_classify(source, items[:middle], asof, check))
                output.update(_classify(source, items[middle:], asof, check))
                continue
            for row in items:
                output[row['id']] = dict(reason='QUOTE_WINDOW_RESOURCE_LIMIT', evidence={})
            continue
        scratch = sqlite3.connect(':memory:')
        try:
            scratch.executescript(SCRATCH_SCHEMA)
            scratch.executemany('INSERT INTO predictions VALUES (' + ','.join('?' for _ in FIELDS) + ')',
                                [tuple(row[k] for k in FIELDS) for row in items])
            scratch.executemany('INSERT INTO quotes VALUES (?,?,?,?,?)', raw)
            scratch.set_progress_handler(lambda: _progress(check), 1000)
            scored, _ = inspect_database(scratch, asof,
                                        max(1, asof - min(r['created'] for r in items) + 1), None)
            for verdict in scored:
                check()
                row = next(item for item in items if item['id'] == verdict['id'])
                record_start = int(row['created'] // 60) * 60 - 600
                evidence = dict(verdict.get('evidence', {}),
                    stream_quote_count_in_loaded_range=sum(q[3] == 'stream' and number(q[1]) is not None
                        and record_start <= q[1] <= row['due'] + 5 for q in raw))
                reason = verdict['verification_reason']
                first_exit = next((q for q in raw if q[3] == 'stream' and number(q[1]) is not None
                                   and q[1] >= row['due']), None)
                first_known = bool(first_exit is not None and first_exit[1] <= asof
                    and number(first_exit[4]) is not None and first_exit[1] <= first_exit[4] <= asof)
                window_open = reason == 'SETTLEMENT_NOT_KNOWN_STREAM' and asof < row['due'] + 5 and not first_known
                if window_open:
                    reason = 'NOT_YET_DUE'
                    evidence = dict(evidence, settlement_window_open=True)
                elif first_exit is not None and first_exit[1] <= row['due'] + 5 and (number(first_exit[2]) is None or first_exit[2] <= 0
                        or number(first_exit[4]) is None
                        or not first_exit[1] <= first_exit[4] <= min(asof, row['due'] + 5)):
                    reason = 'SETTLEMENT_NOT_KNOWN_STREAM'
                    evidence = dict(evidence, invalid_first_settlement=True, label_independent_verified=False,
                        label_verification_reason='INVALID_FIRST_SETTLEMENT', price_verified_outcome=None,
                        price_evidence_strength='invalid_first_stream_settlement')
                if reason == 'TIE_EXCLUDED':
                    if row['outcome'] != 'TIE':
                        reason = 'STORED_OUTCOME_MISMATCH'
                    elif (number(row.get('exit')) is None or number(evidence.get('settlement_price')) is None
                          or not math.isclose(row['exit'], evidence['settlement_price'], rel_tol=1e-10, abs_tol=1e-12)):
                        reason = 'STORED_EXIT_MISMATCH'
                output[row['id']] = dict(reason=reason, evidence=evidence,
                    verified_outcome=verdict.get('verified_outcome'),
                    independent_verified=reason == 'VERIFIED')
        finally:
            scratch.close()
    if set(output) != {row['id'] for row in rows}:
        raise ValueError('ARCHIVE_OCCURRENCE_REPLAY_JOIN_MISMATCH')
    return output


def _progress(check):
    check()
    return 0


def _metadata(db):
    row = db.execute("SELECT value FROM metadata WHERE key='run'").fetchone()
    return json.loads(row[0]) if row else None


def _save(db, meta):
    db.execute("INSERT OR REPLACE INTO metadata VALUES ('run',?)", (_packed(meta),))


def _primary(row, verdict):
    reason = verdict['reason']
    if reason == 'QUOTE_WINDOW_RESOURCE_LIMIT':
        return 'resource_limit', reason
    if reason in ('INVALID_ASSET_KEY', 'CREATION_AFTER_QUOTE_ASOF'):
        return 'key_mismatch', reason
    primary, subreason = classify_reason(row, reason, verdict.get('asof', 0), verdict.get('evidence'))
    if reason == 'NOT_YET_DUE':
        return 'not_yet_due', ('SETTLEMENT_WINDOW_STILL_OPEN' if verdict.get('evidence', {}).get('settlement_window_open')
                               else 'DUE_AFTER_FROZEN_QUOTE_ASOF')
    if verdict.get('evidence', {}).get('invalid_first_settlement'):
        subreason = 'INVALID_FIRST_SETTLEMENT_NO_LATER_TICK_SUBSTITUTION'
    return primary, subreason


def _store_batch(db, meta, rows, verdicts, now, asof, check):
    reasons = Counter(meta['reason_counts'])
    lifetime = Counter(meta['lifetime_reason_counts'])
    for row in rows:
        check()
        verdict = dict(verdicts[row['id']], asof=asof)
        primary, subreason = _primary(row, verdict)
        natural = _key_id(row)
        previous = db.execute('SELECT first_prediction_id,occurrences,first_state_hash,copy_conflicts,'
                              'any_verified,verified_outcome,verified_conflict FROM forecast_keys WHERE key_id=?',
                              (natural,)).fetchone()
        signature = _hash({k: row[k] for k in ('status', 'outcome', 'exit', 'model_version')})
        verified = bool(verdict.get('independent_verified'))
        outcome = verdict.get('verified_outcome') if verified else None
        duplicate = previous is not None
        underlying = primary
        if previous is None:
            first = row['id']
            db.execute('INSERT INTO forecast_keys VALUES (?,?,?,?,?,?,?,?)',
                       (natural, first, 1, signature, 0, int(verified), outcome, 0))
            meta['unique_forecasts'] += 1
            meta['strict_verified_unique'] += int(verified)
        else:
            first, count, old_signature, conflicts, old_verified, old_outcome, verified_conflict = previous
            old_good = bool(old_verified and not conflicts and not verified_conflict)
            mismatch = signature != old_signature
            conflicts += int(mismatch)
            verified_conflict = bool(verified_conflict or (verified and old_verified and outcome != old_outcome))
            any_verified = bool(old_verified or verified)
            retained_outcome = old_outcome if old_verified else outcome
            new_good = bool(any_verified and not conflicts and not verified_conflict)
            db.execute('UPDATE forecast_keys SET occurrences=?,copy_conflicts=?,any_verified=?,verified_outcome=?,'
                       'verified_conflict=? WHERE key_id=?',
                       (count + 1, conflicts, int(any_verified), retained_outcome, int(verified_conflict), natural))
            meta['strict_verified_unique'] += int(new_good) - int(old_good)
            meta['duplicate_occurrences'] += 1
            meta['copy_conflict_occurrences'] += int(mismatch)
            primary = 'duplicate'
            subreason = 'DUPLICATE_STORED_STATE_CONFLICT' if mismatch else 'EXACT_NATURAL_KEY_DUPLICATE'
        lifetime[primary] += 1
        if row['id'] <= meta['frozen_max_id']:
            reasons[primary] += 1
            meta['processed_frozen'] += 1
        evidence = verdict.get('evidence', {})
        db.execute('INSERT INTO occurrences VALUES (' + ','.join('?' for _ in range(21)) + ')',
                   (row['id'], natural, int(duplicate), first, primary, underlying, verdict['reason'], subreason,
                    _registration(row), row['status'], row['outcome'], _packed(row['exit']), row['model_version'], row['runtime_run_id'],
                    int(verified), outcome, int(evidence.get('label_independent_verified') is True),
                    now, asof, _hash(row), _packed(evidence),))
        meta['processed'] += 1
        meta['cursor_id'] = row['id']
        meta['anchor_hash'] = _anchor(row)
    meta['reason_counts'] = dict(sorted(reasons.items()))
    meta['lifetime_reason_counts'] = dict(sorted(lifetime.items()))


def _status(meta, now, state, *, pending=None, error=None):
    result = dict(state=state, running=state not in ('stopped', 'finished'), enabled=True,
                  mode='READ_ONLY_ARCHIVE_AUDIT', at_utc=datetime.fromtimestamp(now, timezone.utc).isoformat(),
                  evaluated_at=now, pid=os.getpid(), source_read_only=True, trading_enabled=False,
                  source_scope='single_primary_analysis_database',
                  snapshot_kind='frozen_ID_membership_and_quote_asof_latest_stored_state_per_batch',
                  source_is_historical_snapshot=False, reason_codes=[error] if error else [], pending_id=pending,
                  profitability_claim=False)
    if meta:
        result.update({k: meta[k] for k in ('frozen_asof', 'frozen_max_id', 'frozen_total', 'cursor_id',
            'processed', 'processed_frozen', 'initial_complete', 'unique_forecasts', 'duplicate_occurrences',
            'copy_conflict_occurrences', 'strict_verified_unique', 'reason_counts', 'lifetime_reason_counts')})
        result['completion_fraction'] = meta['processed_frozen'] / meta['frozen_total'] if meta['frozen_total'] else 1.0
        result['full_frozen_cohort_classified'] = meta['initial_complete']
        result['independent_replay_complete'] = meta['initial_complete'] and not meta['reason_counts'].get('resource_limit')
        result['independent_replay_complete_scope'] = 'all_records_examined_without_resource_limits_not_all_labels_verified'
        result['schema_version'] = VERSION
    return result


def render_report(status):
    lines = ['# Возобновляемый аудит архива', '', 'Состояние: ' + status['state'] + '.',
             'Источник открыт только для чтения; торговые команды не выполняются.', '',
             'Снимок — фиксированные ID и момент доступности котировок. Состояния записей прочитаны '
             'в соответствующей порции; это не восстановленная историческая копия SQLite.', '']
    if 'frozen_total' in status:
        lines += [f"Начальная когорта: {status['processed_frozen']} / {status['frozen_total']} записей.",
                  f"Всего обработано: {status['processed']}; уникальных ключей: {status['unique_forecasts']}.",
                  f"Дубли: {status['duplicate_occurrences']}; конфликты копий: {status['copy_conflict_occurrences']}.",
                  f"Уникальных ключей со строгим пересчётом без конфликта копий: {status['strict_verified_unique']}.",
                  '', '| Причина в начальной когорте | Записи |', '|---|---:|']
        lines += [f'| {key} | {value} |' for key, value in status['reason_counts'].items()]
    if status['reason_codes']:
        lines += ['', 'Причина остановки/недоступности: ' + ', '.join(status['reason_codes']) + '.']
    lines += ['', 'Записанный WIN/LOSS не равен независимо подтверждённому исходу. Версии модели '
              'сохраняются отдельно; архив не выдаётся за проверку текущей стратегии или прибыльности.']
    return '\n'.join(lines) + '\n'


def _publish(folder, status):
    atomic_json(folder / 'status.json', status)
    _atomic_write(folder / 'report.md', render_report(status))


def run_cycle(folder, *, now=None, batch_size=128, budget_seconds=30):
    now = time.time() if now is None else now
    if number(now) is None or now <= 0:
        raise ValueError('Positive finite now required')
    if type(batch_size) is not int or not 1 <= batch_size <= MAX_BATCH:
        raise ValueError('Batch size must be an integer in 1..512')
    if number(budget_seconds) is None or not 0 < budget_seconds <= 60:
        raise ValueError('Budget must be positive and at most sixty seconds')
    folder = Path(folder).resolve()
    output = folder / 'archive_audit'
    output.mkdir(parents=True, exist_ok=True)
    lock = InstanceLock(output / 'cycle.lock')
    if not lock.acquire():
        return _status(None, now, 'busy', error='ARCHIVE_CYCLE_ALREADY_RUNNING')
    source = state_db = None
    budget = _Budget(output / 'stop.request', budget_seconds)
    meta = None
    status = _status(None, now, 'in_progress')
    try:
        budget.check()
        state_db = sqlite3.connect(output / 'audit.sqlite3', timeout=1)
        state_db.executescript(SCHEMA)
        meta = _metadata(state_db)
        state_db.set_progress_handler(lambda: int(budget.cancelled()), 1000)
        path = (folder / 'analysis.sqlite3').resolve(strict=True)
        stat = path.stat()
        identity = dict(path=os.path.normcase(str(path)), device=stat.st_dev, inode=stat.st_ino)
        source = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)
        source.execute('PRAGMA query_only=ON')
        source.set_progress_handler(lambda: int(budget.cancelled()), 1000)
        source.execute('BEGIN')
        select, schema = _source_schema(source)
        # Do not rescan the entire predictions table in every small batch.
        maximum = source.execute('SELECT COALESCE(MAX(id),0) FROM predictions').fetchone()[0]
        minimum = source.execute('SELECT COALESCE(MIN(id),1) FROM predictions').fetchone()[0]
        if type(maximum) is not int or maximum < 0 or minimum < 1:
            raise ValueError('ARCHIVE_POSITIVE_INTEGER_ID_DOMAIN_REQUIRED')
        if meta is None:
            total = source.execute('SELECT COUNT(*) FROM predictions').fetchone()[0]
            meta = dict(version=VERSION, identity=identity, schema_hash=schema, frozen_max_id=maximum,
                frozen_total=total, frozen_asof=now, cursor_id=0, anchor_hash=None,
                processed=0, processed_frozen=0, initial_complete=False, last_observed_at=now,
                unique_forecasts=0, duplicate_occurrences=0, copy_conflict_occurrences=0,
                strict_verified_unique=0, reason_counts={}, lifetime_reason_counts={},
                replay_rule=REPLAY_RULE_VERSION, parameters_hash=PARAMETERS_HASH)
            with state_db:
                _save(state_db, meta)
        else:
            if (meta['version'] != VERSION or meta['identity'] != identity or meta['schema_hash'] != schema
                    or meta['replay_rule'] != REPLAY_RULE_VERSION or meta['parameters_hash'] != PARAMETERS_HASH):
                raise ValueError('ARCHIVE_SOURCE_OR_SCORER_IDENTITY_CHANGED')
            if maximum < max(meta['frozen_max_id'], meta['cursor_id']) or now < meta['last_observed_at']:
                raise ValueError('ARCHIVE_SOURCE_OR_CLOCK_REWOUND')
            if meta['anchor_hash']:
                row = source.execute('SELECT ' + select + ' FROM predictions WHERE id=?', (meta['cursor_id'],)).fetchone()
                if row is None or _anchor(dict(zip(FIELDS, row)), meta['anchor_hash'].split(':', 1)[0]) != meta['anchor_hash']:
                    raise ValueError('ARCHIVE_CHECKPOINT_ANCHOR_CHANGED')
        budget.check()
        initial = not meta['initial_complete']
        highwater = meta['frozen_max_id'] if initial else maximum
        raw = source.execute('SELECT ' + select + ' FROM predictions WHERE id>? AND id<=? '
                             'ORDER BY id LIMIT ?', (meta['cursor_id'], highwater, batch_size)).fetchall()
        rows = [dict(zip(FIELDS, row)) for row in raw]
        pending = None
        if not initial:
            mature = []
            for row in rows:
                created, due = number(row['created']), number(row['due'])
                if (created is not None and due is not None and 0 <= created <= now + 5
                        and abs(due - created - 60) <= 1e-6 and (due + 5 > now
                            or (row['status'] == 'PENDING' and now < due + 300))):
                    pending = row['id']
                    break
                mature.append(row)
            rows = mature
        asof = meta['frozen_asof'] if initial else now
        verdicts = _classify(source, rows, asof, budget.check)
        budget.check()
        next_meta = json.loads(_packed(meta))
        with state_db:
            _store_batch(state_db, next_meta, rows, verdicts, now, asof, budget.check)
            if initial and (not raw or next_meta['cursor_id'] >= meta['frozen_max_id']):
                retained = source.execute('SELECT COUNT(*) FROM predictions WHERE id<=?',
                                          (meta['frozen_max_id'],)).fetchone()[0]
                if next_meta['processed_frozen'] != meta['frozen_total'] or retained != meta['frozen_total']:
                    raise ValueError('ARCHIVE_FROZEN_MEMBERSHIP_COUNT_CHANGED')
                next_meta['initial_complete'] = True
                next_meta['frozen_completed_at'] = now
                next_meta['frozen_unique_summary'] = {key: next_meta[key] for key in (
                    'unique_forecasts', 'duplicate_occurrences', 'copy_conflict_occurrences', 'strict_verified_unique')}
            next_meta['last_observed_at'] = now
            budget.check()
            _save(state_db, next_meta)
        meta = next_meta
        state = 'complete' if initial and meta['initial_complete'] else 'monitoring' if meta['initial_complete'] else 'in_progress'
        status = _status(meta, now, state, pending=pending)
    except (_Cancelled, sqlite3.Error, OSError, ValueError, KeyError, TypeError) as error:
        if state_db is not None:
            state_db.set_progress_handler(None, 0)
            state_db.rollback()
            meta = _metadata(state_db)
        code = budget.reason or str(error) if isinstance(error, ValueError) else budget.reason or 'ARCHIVE_SOURCE_UNAVAILABLE'
        status = _status(meta, now, 'stopped' if code == 'ARCHIVE_STOP_REQUESTED' else 'unavailable', error=code)
    finally:
        if source is not None:
            source.close()
        if state_db is not None:
            state_db.close()
        status['elapsed_seconds'] = max(0.0, time.monotonic() - budget.started)
        try:
            _publish(output, status)
        finally:
            lock.close()
    return status


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder', type=Path, required=True)
    parser.add_argument('--deadline', type=float)
    parser.add_argument('--batch-size', type=int, default=128)
    parser.add_argument('--budget-seconds', type=float, default=30)
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args(argv)
    started = time.time()
    deadline = started + 43200 if args.deadline is None else args.deadline
    if number(deadline) is None or not started < deadline <= started + 43200:
        parser.error('Deadline must be positive and at most twelve hours ahead')
    if not 1 <= args.batch_size <= MAX_BATCH or not 0 < args.budget_seconds <= 60:
        parser.error('Batch size 1..512 and budget (0,60] required')
    output = args.folder.resolve() / 'archive_audit'
    output.mkdir(parents=True, exist_ok=True)
    lock = InstanceLock(output / 'worker.lock')
    if not lock.acquire():
        return 3
    end = time.monotonic() + deadline - started
    latest = None
    try:
        while not (output / 'stop.request').exists() and time.monotonic() < end:
            status = run_cycle(args.folder, batch_size=args.batch_size, budget_seconds=args.budget_seconds)
            latest = status
            if args.once:
                latest.update(running=False, one_shot=True)
                _publish(output, latest)
                return 0 if status['state'] != 'unavailable' else 1
            pause = min(end, time.monotonic() + (30 if status['state'] == 'unavailable' else CYCLE_INTERVAL))
            while not (output / 'stop.request').exists() and time.monotonic() < pause:
                time.sleep(max(0.0, min(.2, pause - time.monotonic())))
        if latest is None:
            latest = _status(None, time.time(), 'finished')
        latest.update(state='stopped' if (output / 'stop.request').exists() else 'finished',
                      running=False, at_utc=datetime.now(timezone.utc).isoformat())
        _publish(output, latest)
        return 0
    finally:
        lock.close()


if __name__ == '__main__':
    raise SystemExit(main())
