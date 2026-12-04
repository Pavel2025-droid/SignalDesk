"""Account for every forecast in a prior offline audit without changing ledgers.

Stored labels, strict independent replay, and duplicate occurrences are separate
facts. The original audit's source order, time window, bound and natural key are
retained. A later read cannot prove an unavailable historical SQLite snapshot.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict, deque
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import shutil
import sqlite3
import tempfile
import zipfile

from .model_validation import columns, number, replay_predictions
from .project_audit import open_readonly


NATURAL_FIELDS = ('asset','model','created','due','entry_ts','entry','direction')
REQUIRED = set(NATURAL_FIELDS) | {'status','outcome'}
LABELS = frozenset(('WIN','LOSS','TIE'))
REASON_DEFINITIONS = {
    'valid_verified':'At least one copy passes the original strict replay; verified copies do not disagree.',
    'not_yet_due':'The forecast due timestamp is later than the original audit as-of.',
    'timeout_void':'A stored VOID/timeout/missing-quote state; not an absent database outcome field.',
    'quote_missing':'No usable exact-key entry/settlement stream observation is retained.',
    'quote_gap':'Some stream evidence exists but the required entry/history/settlement coverage fails.',
    'key_mismatch':'An explicit stored key inconsistency is evidenced; no aliases are invented or used.',
    'history_only_unverifiable':'Historical/non-stream evidence exists where independent stream proof is missing.',
    'entry_integrity':'Entry value/timestamp or entry freshness fails the frozen replay rule.',
    'direction_integrity':'Direction fails independent replay or is invalid.',
    'exit_integrity':'Stored exit differs from the selected stream settlement.',
    'outcome_integrity':'Stored outcome disagrees with replay, or verified copies conflict.',
    'prediction_integrity':'Numeric fields or the fixed horizon are invalid.',
    'tie':'A tie is outside the directional WIN/LOSS cohort.',
    'unverifiable':'Unsupported schema/model or an unresolved non-closed state.',
}


def _json(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def _safe(value):
    if isinstance(value,float) and not math.isfinite(value):
        return {'nonfinite':repr(value)}
    if isinstance(value,dict):return {k:_safe(v) for k,v in value.items()}
    if isinstance(value,(tuple,list)):return [_safe(v) for v in value]
    return value


def natural_key(row):
    """Exactly the project audit key, including no model-version aliasing."""
    return tuple(row.get(k) for k in NATURAL_FIELDS)


def key_id(row):
    # SQLite INTEGER and REAL keys compare equal in the original Python tuple.
    values=[float(v) if type(v) in (int,float) and math.isfinite(v) else v for v in natural_key(row)]
    return hashlib.sha256(_json(_safe(values)).encode('utf-8')).hexdigest()


def _match_key(row):
    return natural_key(row)+tuple(row.get(k) for k in ('status','outcome','exit','model_version'))


def classify_reason(row,verification_reason,now,evidence=None):
    """One primary reason; stored state and the strict replay reason stay intact.

    Primary precedence is verified, not due, recorded void, then the replay
    failure. A non-stream quote is evidence of history availability, not proof
    of a usable live quote. Asset aliases are never inferred.
    """
    evidence=evidence or {}
    if verification_reason=='VERIFIED':return 'valid_verified','STRICT_REPLAY_PASSED'
    if verification_reason=='VERIFIED_COPY_CONFLICT':return 'outcome_integrity',verification_reason
    if number(row.get('due')) is not None and row['due']>now:return 'not_yet_due','DUE_AFTER_ORIGINAL_ASOF'
    status=row.get('status');outcome=row.get('outcome')
    if status in ('VOID','TIMEOUT','TIMED_OUT') or outcome in ('MISSING_QUOTE','TIMEOUT','VOID'):
        return 'timeout_void',str(status or 'UNKNOWN')+'_'+str(outcome or 'NO_OUTCOME')
    if verification_reason=='TIE_EXCLUDED':return 'tie','REPLAY_TIE'
    if verification_reason in ('INVALID_NUMERIC','INVALID_HORIZON'):
        return 'prediction_integrity',verification_reason
    if verification_reason=='INVALID_PREDICTION':
        return ('direction_integrity' if row.get('direction') not in ('call','put') else 'entry_integrity'),verification_reason
    if verification_reason in ('ENTRY_TIMESTAMP_IN_FUTURE','STALE_ENTRY','STORED_ENTRY_MISMATCH'):
        return 'entry_integrity',verification_reason
    if verification_reason=='DIRECTION_REPLAY_MISMATCH':return 'direction_integrity',verification_reason
    if verification_reason=='STORED_EXIT_MISMATCH':return 'exit_integrity',verification_reason
    if verification_reason=='STORED_OUTCOME_MISMATCH':return 'outcome_integrity',verification_reason
    if verification_reason in ('ENTRY_NOT_KNOWN_STREAM','INCOMPLETE_STREAM_HISTORY','SETTLEMENT_NOT_KNOWN_STREAM'):
        if evidence.get('asset_key_mismatch_evidence'):
            return 'key_mismatch','EXPLICIT_KEY_INCONSISTENCY_NO_ALIAS_USED'
        if ((verification_reason=='ENTRY_NOT_KNOWN_STREAM' and evidence.get('history_quote_at_entry_count',0)>0)
                or (verification_reason=='INCOMPLETE_STREAM_HISTORY' and evidence.get('history_quotes_in_missing_minute',0)>0)):
            return 'history_only_unverifiable',verification_reason
        if verification_reason=='ENTRY_NOT_KNOWN_STREAM' and evidence.get('entry_stream_present'):
            return 'quote_gap','ENTRY_STREAM_RECEIVED_AFTER_FORMATION_OR_BEFORE_QUOTE'
        return ('quote_gap' if evidence.get('stream_quote_count_in_loaded_range',0)>0 else 'quote_missing'),verification_reason
    return 'unverifiable',verification_reason


@contextmanager
def source_database(label):
    """Open precisely one listed source/member. Archive data is temporary only."""
    if '::' not in label:
        with open_readonly(label) as db:yield db
        return
    filename,member=label.split('::',1)
    with zipfile.ZipFile(filename) as archive,tempfile.TemporaryDirectory(prefix='signaldesk_labels_') as folder:
        target=Path(folder)/'analysis.sqlite3'
        for suffix in ('','-wal','-shm'):
            try:info=archive.getinfo(member+suffix)
            except KeyError:
                if not suffix:raise
                continue
            if info.file_size>2*1024**3:raise ValueError('Archive member exceeds original 2 GiB bound')
            with archive.open(info) as original,Path(str(target)+suffix).open('wb') as output:
                shutil.copyfileobj(original,output)
        with open_readonly(target) as db:yield db


def source_metadata(label):
    path=Path(label.split('::',1)[0]);stat=path.stat()
    result=dict(source=label,container_size=stat.st_size,
        container_mtime_utc=datetime.fromtimestamp(stat.st_mtime,timezone.utc).isoformat())
    if '::' in label:
        with zipfile.ZipFile(path) as archive:
            member=archive.getinfo(label.split('::',1)[1])
            result.update(member_size=member.file_size,member_crc32=f'{member.CRC:08x}',archive_member=member.filename)
    else:
        wal=Path(str(path)+'-wal')
        if wal.exists():
            st=wal.stat();result['wal_size']=st.st_size
            result['wal_mtime_utc']=datetime.fromtimestamp(st.st_mtime,timezone.utc).isoformat()
    return result


def inspect_database(db,now,window_seconds,maximum):
    """One stream/history quote pass via the unchanged strict replay scorer."""
    available=columns(db,'predictions')
    if not REQUIRED<=available:return [],dict(examined=0,records=[],rejections=[],excluded={'SOURCE_SCHEMA_UNSUPPORTED':1},truncated=False)
    names=list(NATURAL_FIELDS)+['status','outcome']
    names += [k for k in ('exit','model_version','id') if k in available]
    sql='SELECT '+','.join(names)+' FROM predictions WHERE created BETWEEN ? AND ? ORDER BY created DESC,asset,model'
    args=[now-window_seconds,now]
    if maximum is not None:sql+=' LIMIT ?';args.append(maximum)
    rows=[dict(zip(names,r)) for r in db.execute(sql,args)]
    replay=replay_predictions(db,now,window_seconds=window_seconds,max_predictions=maximum,include_evidence=True)
    matched=defaultdict(deque)
    for row in replay['records']:matched[_match_key(row)].append(dict(row,reason='VERIFIED'))
    for row in replay['rejections']:matched[_match_key(row)].append(row)
    result=[]
    for row in rows:
        candidates=matched[_match_key(row)]
        verdict=candidates.popleft() if candidates else dict(row,reason='SOURCE_SCHEMA_UNSUPPORTED')
        evidence=verdict.get('evidence',{})
        primary,subreason=classify_reason(row,verdict['reason'],now,evidence)
        result.append(dict(row,verification_reason=verdict['reason'],primary_reason=primary,subreason=subreason,
            evidence=evidence,independent_verified=verdict['reason']=='VERIFIED',
            verified_outcome=verdict.get('verified_outcome'),verified_exit=verdict.get('verified_exit'),exit_ts=verdict.get('exit_ts')))
    if any(matched.values()):raise AssertionError('Replay occurrence join left unmatched records')
    return result,replay


SCHEMA='''
CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE sources(source_id INTEGER PRIMARY KEY,source TEXT NOT NULL,provenance_json TEXT NOT NULL);
CREATE TABLE occurrences(occurrence_id INTEGER PRIMARY KEY,key_id TEXT NOT NULL,source_id INTEGER NOT NULL,
 source_prediction_id INTEGER,is_duplicate INTEGER NOT NULL,stored_status TEXT,stored_outcome TEXT,stored_exit REAL,
 model_version TEXT,independent_verified INTEGER NOT NULL,verified_outcome TEXT,verified_exit REAL,exit_ts REAL,
 primary_reason TEXT NOT NULL,verification_reason TEXT NOT NULL,subreason TEXT NOT NULL,evidence_json TEXT NOT NULL);
CREATE TABLE forecasts(key_id TEXT PRIMARY KEY,asset TEXT,model TEXT,model_version TEXT,created REAL,due REAL,
 entry_ts REAL,entry REAL,direction TEXT,stored_status TEXT,stored_outcome TEXT,stored_exit REAL,
 stored_label_present INTEGER NOT NULL,stored_directional_label_present INTEGER NOT NULL,
 any_copy_label_present INTEGER NOT NULL,any_copy_directional_label_present INTEGER NOT NULL,
 independent_verified INTEGER NOT NULL,verified_outcome TEXT,verified_exit REAL,exit_ts REAL,
 primary_reason TEXT NOT NULL,verification_reason TEXT NOT NULL,subreason TEXT NOT NULL,
 source TEXT NOT NULL,verified_source TEXT,occurrence_count INTEGER NOT NULL,duplicate_count INTEGER NOT NULL,
 source_count INTEGER NOT NULL,status_outcome_copy_conflicts INTEGER NOT NULL,
 label_independent_verified INTEGER NOT NULL,label_verification_reason TEXT NOT NULL,price_verified_outcome TEXT,
 conditional_outcome_on_stored_entry TEXT,label_agreement INTEGER,first_stored_label_agreement INTEGER,
 price_evidence_strength TEXT,label_verified_source TEXT,original_snapshot_changed INTEGER NOT NULL,
 observed_snapshot_at_utc TEXT NOT NULL,
 prior_bar_start REAL,prior_bar_open REAL,prior_bar_close REAL,prior_bar_complete INTEGER,
 prior_candle_direction TEXT,formation_closes_10_json TEXT,regime_efficiency REAL,evidence_json TEXT NOT NULL);
'''


def _insert(db,table,rows):
    if not rows:return
    fields=list(rows[0])
    db.executemany('INSERT INTO '+table+'('+','.join(fields)+') VALUES ('+','.join('?' for _ in fields)+')',
        [tuple(row.get(k) for k in fields) for row in rows])


def build_label_coverage(audit_path,output_dir,progress=None):
    """Export complete accounting for the exact prior report source list/window."""
    audit_path=Path(audit_path);original_bytes=audit_path.read_bytes();original=json.loads(original_bytes)
    now=datetime.fromisoformat(original['at_utc']).timestamp()
    window=original['window_seconds'];maximum=original.get('prediction_limit_per_dataset')
    if number(now) is None or number(window) is None or window<=0:raise ValueError('Invalid original audit window')
    target=Path(output_dir);target.mkdir(parents=True,exist_ok=True)
    destination=target/'records.sqlite3';temporary=target/'records.sqlite3.tmp'
    if temporary.exists():raise FileExistsError('An incomplete records.sqlite3.tmp already exists')
    if destination.exists():raise FileExistsError('Refusing to replace an existing coverage export')
    output=sqlite3.connect(temporary)
    output.executescript(SCHEMA);output.execute('PRAGMA synchronous=NORMAL')
    unique={};occurrence_buffer=[];sources=[];occurrence_count=0;duplicate_count=0;copy_conflicts=0
    original_at=original['at_utc'];created_at=datetime.now(timezone.utc).isoformat()
    run_code_sha256={}
    for module_name in ('label_coverage.py','model_validation.py'):
        code=Path(__file__).with_name(module_name).read_bytes()
        run_code_sha256[module_name]=hashlib.sha256(code).hexdigest()
        (target/('run_source_'+module_name)).write_bytes(code)
    def notify(event):
        import os
        event=dict(event,pid=os.getpid(),updated_at_utc=datetime.now(timezone.utc).isoformat())
        pending=target/'progress.json.tmp';pending.write_text(_json(event),encoding='utf-8');pending.replace(target/'progress.json')
        if progress:progress(event)
    try:
        for source_id,dataset in enumerate(original['datasets'],1):
            label=dataset['source'];provenance=source_metadata(label)
            notify(dict(phase='reading_source',source_id=source_id,source=label,unique_so_far=len(unique)))
            with source_database(label) as source:
                records,replay=inspect_database(source,now,window,maximum)
            selected_digest=hashlib.sha256()
            provenance.update(original_examined=dataset['prediction_replay']['examined'],selected_count=len(records),
                selected_count_matches_original=len(records)==dataset['prediction_replay']['examined'],
                replay_verified=len(replay['records']),original_replay_verified=dataset['verified']['n'],
                replay_excluded=replay['excluded'],original_replay_excluded=dataset['prediction_replay']['excluded'],
                truncated=bool(replay['truncated']),read_at_utc=datetime.now(timezone.utc).isoformat())
            provenance['source_container_modified_after_original_asof']=datetime.fromisoformat(provenance['container_mtime_utc']).timestamp()>now
            provenance['source_wal_modified_after_original_asof']=bool(provenance.get('wal_mtime_utc') and datetime.fromisoformat(provenance['wal_mtime_utc']).timestamp()>now)
            changed=bool(provenance['source_container_modified_after_original_asof'] or provenance['source_wal_modified_after_original_asof']) if '::' not in label else False
            for row in records:
                occurrence_count+=1;identifier=key_id(row);prior=unique.get(identifier);is_duplicate=prior is not None
                selected_digest.update((_json(_safe({k:row.get(k) for k in list(NATURAL_FIELDS)+['status','outcome','exit','model_version']}))+'\n').encode())
                if is_duplicate:
                    duplicate_count+=1;prior['count']+=1;prior['sources'].add(source_id)
                    prior['original_snapshot_changed'] |= changed
                    if (prior['first'].get('status'),prior['first'].get('outcome'))!=(row.get('status'),row.get('outcome')):
                        prior['conflicts']+=1;copy_conflicts+=1
                    # First raw state remains intact. A CLOSED copy supplies the
                    # diagnostic reason in preference to an earlier open copy.
                    if prior['candidate'].get('status')!='CLOSED' and row.get('status')=='CLOSED':
                        prior['candidate']=row
                else:
                    prior=dict(first=row,first_source=label,candidate=row,count=1,sources={source_id},conflicts=0,
                        verified={},price_verified={},any_label=False,any_directional=False,
                        original_snapshot_changed=changed,observed_snapshot_at_utc=provenance['read_at_utc'])
                    unique[identifier]=prior
                prior['any_label'] |= row.get('outcome') in LABELS
                prior['any_directional'] |= row.get('outcome') in ('WIN','LOSS')
                if row['independent_verified']:
                    prior['verified'].setdefault(row['verified_outcome'],(row,label))
                if row['evidence'].get('label_independent_verified'):
                    prior['price_verified'].setdefault(row['evidence']['price_verified_outcome'],(row,label))
                occurrence_buffer.append(dict(occurrence_id=occurrence_count,key_id=identifier,source_id=source_id,
                    source_prediction_id=row.get('id'),is_duplicate=int(is_duplicate),stored_status=row.get('status'),
                    stored_outcome=row.get('outcome'),stored_exit=row.get('exit'),model_version=row.get('model_version'),
                    independent_verified=int(row['independent_verified']),verified_outcome=row.get('verified_outcome'),
                    verified_exit=row.get('verified_exit'),exit_ts=row.get('exit_ts'),primary_reason=row['primary_reason'],
                    verification_reason=row['verification_reason'],subreason=row['subreason'],evidence_json=_json(_safe(row['evidence']))))
                if len(occurrence_buffer)>=5000:
                    _insert(output,'occurrences',occurrence_buffer);occurrence_buffer=[]
            provenance['selected_predictions_sha256']=selected_digest.hexdigest()
            sources.append(provenance)
            output.execute('INSERT INTO sources VALUES (?,?,?)',(source_id,label,_json(_safe(provenance))))
            output.commit()
            notify(dict(phase='source_complete',source_id=source_id,source=label,selected=len(records),verified=len(replay['records']),unique_so_far=len(unique)))
        _insert(output,'occurrences',occurrence_buffer)
        counts=Counter();verification_counts=Counter();stored=Counter();unverified_stored=Counter();cohorts=Counter()
        label_reasons=Counter();label_strength=Counter();label_cohorts=Counter();price_verified_count=price_conflicts=0
        models=Counter();minute_clusters=defaultdict(lambda:[0,0]);forecast_buffer=[];verified_count=wins=0;verified_conflicts=0;noncausal_verified=0
        for identifier,state in unique.items():
            first=state['first'];verified_source=None
            if len(state['verified'])==1:
                chosen,verified_source=next(iter(state['verified'].values()));verified=True
            elif len(state['verified'])>1:
                chosen=dict(state['candidate'],verification_reason='VERIFIED_COPY_CONFLICT',primary_reason='outcome_integrity',subreason='VERIFIED_COPY_CONFLICT')
                verified=False;verified_conflicts+=1
            else:chosen=state['candidate'];verified=False
            reason=chosen['primary_reason'];verification=chosen['verification_reason'];evidence=chosen['evidence']
            price_source=None
            if len(state['price_verified'])==1:
                price_row,price_source=next(iter(state['price_verified'].values()));price_evidence=price_row['evidence'];label_verified=True
                label_reason='PRICE_VERIFIED_LABEL';price_verified_count+=1
            elif len(state['price_verified'])>1:
                price_evidence=evidence;label_verified=False;label_reason='PRICE_VERIFIED_COPY_CONFLICT';price_conflicts+=1
            else:
                price_evidence=evidence;label_verified=False
                label_reason=evidence.get('label_verification_reason',verification)
            label_reasons[label_reason]+=1;label_strength[price_evidence.get('price_evidence_strength','unavailable')]+=1
            label_cohorts[(first.get('outcome') in LABELS,label_verified,verified)]+=1
            counts[reason]+=1;verification_counts[verification]+=1
            stored[(first.get('status'),first.get('outcome'))]+=1
            if not verified:unverified_stored[(first.get('status'),first.get('outcome'))]+=1
            if verified:
                verified_count+=1;wins+=chosen['verified_outcome']=='WIN'
                noncausal_verified+=bool(evidence.get('settlement_received') is not None and evidence.get('settlement_ts') is not None and evidence['settlement_received']<evidence['settlement_ts'])
                models[(first.get('model'),chosen.get('model_version'))]+=1
                cluster=minute_clusters[int(first['created']//60)*60];cluster[0]+=1;cluster[1]+=chosen['verified_outcome']=='WIN'
            cohorts[(bool(first.get('outcome') in LABELS),verified)]+=1
            exported=dict(key_id=identifier,**{k:first.get(k) for k in NATURAL_FIELDS},model_version=chosen.get('model_version'),
                stored_status=first.get('status'),stored_outcome=first.get('outcome'),stored_exit=first.get('exit'),
                stored_label_present=int(first.get('outcome') in LABELS),
                stored_directional_label_present=int(first.get('outcome') in ('WIN','LOSS')),
                any_copy_label_present=int(state['any_label']),any_copy_directional_label_present=int(state['any_directional']),
                independent_verified=int(verified),verified_outcome=chosen.get('verified_outcome') if verified else None,
                verified_exit=chosen.get('verified_exit') if verified else None,exit_ts=chosen.get('exit_ts') if verified else None,
                primary_reason=reason,verification_reason=verification,subreason=chosen['subreason'],
                source=state['first_source'],verified_source=verified_source,occurrence_count=state['count'],
                duplicate_count=state['count']-1,source_count=len(state['sources']),status_outcome_copy_conflicts=state['conflicts'],
                label_independent_verified=int(label_verified),label_verification_reason=label_reason,
                price_verified_outcome=price_evidence.get('price_verified_outcome'),
                conditional_outcome_on_stored_entry=price_evidence.get('conditional_outcome_on_stored_entry'),
                label_agreement=price_evidence.get('label_agreement'),
                first_stored_label_agreement=(first.get('outcome')==price_evidence['price_verified_outcome']) if first.get('outcome') in LABELS and price_evidence.get('price_verified_outcome') else None,
                price_evidence_strength=price_evidence.get('price_evidence_strength','unavailable'),label_verified_source=price_source,
                original_snapshot_changed=int(state['original_snapshot_changed']),observed_snapshot_at_utc=state['observed_snapshot_at_utc'],
                prior_bar_start=evidence.get('prior_bar_start'),prior_bar_open=evidence.get('prior_bar_open'),
                prior_bar_close=evidence.get('prior_bar_close'),prior_bar_complete=int(evidence['prior_bar_complete']) if 'prior_bar_complete' in evidence else None,
                prior_candle_direction=evidence.get('prior_candle_direction'),formation_closes_10_json=_json(evidence['formation_closes_10']) if evidence.get('formation_closes_10') is not None else None,
                regime_efficiency=evidence.get('regime_efficiency'),evidence_json=_json(_safe(evidence)))
            forecast_buffer.append(exported)
            if len(forecast_buffer)>=5000:_insert(output,'forecasts',forecast_buffer);forecast_buffer=[]
        _insert(output,'forecasts',forecast_buffer)
        expected=dict(unique_predictions=original['unique_prediction_count'],duplicate_rows=original['prediction_duplicate_rows'],
            verified=original['verified_unique']['n'],wins=original['verified_unique']['wins'],
            status_outcome_copy_conflicts=original['prediction_copy_conflicts'],verified_outcome_copy_conflicts=original['verified_outcome_copy_conflicts'])
        actual=dict(unique_predictions=len(unique),duplicate_rows=duplicate_count,verified=verified_count,wins=wins,
            status_outcome_copy_conflicts=copy_conflicts,verified_outcome_copy_conflicts=verified_conflicts)
        reconciled={key:actual[key]==value for key,value in expected.items()}
        summary=dict(mode='READ_ONLY_LABEL_COVERAGE',original_at_utc=original_at,original_window_seconds=window,
            original_prediction_limit_per_dataset=maximum,generated_at_utc=created_at,
            original_audit_sha256=hashlib.sha256(original_bytes).hexdigest(),expected_totals=expected,reconstructed_totals=actual,
            run_code_sha256=run_code_sha256,
            verifier_version=replay_predictions.__globals__.get('REPLAY_RULE_VERSION','binary_stream_settlement_v1_legacy_receipt')+'+price_label_diagnostics_v1',
            reconciliation=reconciled,all_expected_totals_match=all(reconciled.values()),
            original_snapshot_available=False,bit_exact_historical_snapshot_claim=False,
            unique_count=len(unique),occurrence_count=occurrence_count,duplicate_occurrence_count=duplicate_count,
            independent_verified_count=verified_count,not_independently_verified_count=len(unique)-verified_count,
            primary_reason_counts={k:counts.get(k,0) for k in REASON_DEFINITIONS},verification_reason_counts=dict(sorted(verification_counts.items())),
            stored_first_state_counts=[dict(status=k[0],outcome=k[1],n=v) for k,v in sorted(stored.items(),key=lambda kv:repr(kv[0]))],
            unverified_stored_first_state_counts=[dict(status=k[0],outcome=k[1],n=v) for k,v in sorted(unverified_stored.items(),key=lambda kv:repr(kv[0]))],
            stored_resolved_label_count=sum(v for (status,outcome),v in stored.items() if outcome in LABELS),
            stored_directional_label_count=sum(v for (status,outcome),v in stored.items() if outcome in ('WIN','LOSS')),
            stored_null_or_empty_outcome_count=sum(v for (status,outcome),v in stored.items() if outcome in (None,'')),
            price_label_independently_verified_count=price_verified_count,price_label_copy_conflicts=price_conflicts,
            strict_verified_settlement_received_before_quote_timestamp_count=noncausal_verified,
            label_verification_reason_counts=dict(sorted(label_reasons.items())),price_evidence_strength_counts=dict(sorted(label_strength.items())),
            three_level_label_cross=[dict(stored_label_present=k[0],price_label_verified=k[1],full_replay_verified=k[2],n=v) for k,v in sorted(label_cohorts.items())],
            unique_predictions_in_sources_modified_after_original_asof=sum(s['original_snapshot_changed'] for s in unique.values()),
            verified_model_cohorts=[dict(model=k[0],model_version=k[1],n=v) for k,v in sorted(models.items(),key=lambda kv:repr(kv[0]))],
            stored_label_verification_cross=[dict(stored_label_present=k[0],independent_verified=k[1],n=v) for k,v in sorted(cohorts.items())],
            verified_minute_clusters=[dict(created_minute_utc=k,n=v[0],wins=v[1]) for k,v in sorted(minute_clusters.items())],
            source_count=len(sources),sources=sources,reason_definitions=REASON_DEFINITIONS,
            precedence='verified; future due; stored void/timeout; replay failure; one CLOSED diagnostic copy preferred, raw first state retained',
            limitations=[
                'The original audit preserved aggregate reports, not its database snapshots. Sources were re-read later at the original cutoff; matching aggregates do not establish bit-exact historical states.',
                'The first raw status/outcome and all copy occurrences are retained separately from any-copy independent verification.',
                'MISSING_QUOTE is a recorded void reason, not WIN/LOSS and not a NULL outcome field.',
                'No symbol aliases are inferred; key_mismatch remains zero without explicit evidence.',
                'The run source and verifier version are preserved. A newer causal-receipt verifier can differ from the original audit; reconciliation reports the difference explicitly.',
                'Historical payout, stake and realized cash PnL are unavailable for predictions; current payout is never substituted.',
                'Historical source ledger timestamps are not an event-sourced history of later status edits.',
            ])
        if sum(counts.values())!=len(unique) or occurrence_count!=len(unique)+duplicate_count:
            raise AssertionError('Coverage accounting does not balance')
        if counts['valid_verified']!=verified_count:raise AssertionError('Verified category accounting mismatch')
        for key,value in summary.items():output.execute('INSERT INTO metadata VALUES (?,?)',(key,_json(_safe(value))))
        output.executescript('CREATE INDEX occurrences_key ON occurrences(key_id); CREATE INDEX forecasts_verified_time ON forecasts(independent_verified,created); CREATE INDEX forecasts_reason ON forecasts(primary_reason);')
        output.commit();output.close();temporary.replace(destination)
        (target/'original_audit.json').write_bytes(original_bytes)
        (target/'coverage.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
        (target/'coverage.md').write_text(render_report(summary),encoding='utf-8')
        notify(dict(phase='complete',unique_count=len(unique),verified_count=verified_count,all_expected_totals_match=summary['all_expected_totals_match']))
        return summary
    except BaseException:
        output.close()
        raise


def render_report(summary):
    lines=['# Покрытие меток прогнозов','',f"Исходный cutoff UTC: {summary['original_at_utc']}.",
        f"Уникальных прогнозов: {summary['unique_count']}; повторных occurrences: {summary['duplicate_occurrence_count']}.",
        f"Независимо подтверждены строгим replay: {summary['independent_verified_count']}; остальные: {summary['not_independently_verified_count']}.",
        f"Сохранённый WIN/LOSS: {summary['stored_directional_label_count']}; WIN/LOSS/TIE: {summary['stored_resolved_label_count']}; NULL/пустой outcome: {summary['stored_null_or_empty_outcome_count']}.",
        f"Независимая проверка метки по входу и выходу, без gates истории/SMA: {summary['price_label_independently_verified_count']}.",
        'Остаток вне независимой проверки не является количеством отсутствующих исходов.','',
        '| Единственная основная причина | Уникальных |','|---|---:|']
    lines += [f'| {k} | {v} |' for k,v in summary['primary_reason_counts'].items()]
    lines += ['','| Сохранённый статус | Сохранённый outcome | Уникальных |','|---|---|---:|']
    lines += [f"| {r['status']} | {r['outcome']} | {r['n']} |" for r in summary['stored_first_state_counts']]
    lines += ['',f"Совпадение контрольных агрегатов: {summary['all_expected_totals_match']}. Историческая побайтовая идентичность снимкам не заявляется.",'',
        'records.sqlite3: forecasts — одна строка на natural key; occurrences — каждая исходная запись, повторы помечены is_duplicate=1; sources — происхождение; metadata — окно, cutoff и контрольные суммы.','']
    lines += ['- '+v for v in summary['limitations']]
    return '\n'.join(lines)+'\n'


def iter_verified_records(path):
    with open_readonly(path) as db:
        db.row_factory=sqlite3.Row
        for row in db.execute('SELECT * FROM forecasts WHERE independent_verified=1 ORDER BY created,asset,key_id'):
            result=dict(row)
            result['formation_closes_10']=json.loads(result.pop('formation_closes_10_json') or 'null')
            yield result


def lower_priority():
    try:
        import os
        if os.name=='nt':
            import ctypes
            kernel=ctypes.windll.kernel32
            kernel.SetPriorityClass.argtypes=(ctypes.c_void_p,ctypes.c_uint32)
            kernel.SetPriorityClass.restype=ctypes.c_int
            kernel.SetPriorityClass(ctypes.c_void_p(-1),0x00004000)
        else:os.nice(10)
    except (OSError,AttributeError):pass


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args(argv);lower_priority()
    summary=build_label_coverage(args.audit,args.output_dir,progress=lambda value:print(_json(value),flush=True))
    print(_json({k:summary[k] for k in ('unique_count','duplicate_occurrence_count','independent_verified_count','not_independently_verified_count','all_expected_totals_match')}),flush=True)
    return 0 if summary['all_expected_totals_match'] else 2


if __name__=='__main__':raise SystemExit(main())
