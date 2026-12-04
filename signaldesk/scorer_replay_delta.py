"""Causal-clock scoring delta over a frozen legacy coverage export only.

No source quotes, broker sessions or model decisions are read. The original
verified key population is frozen, and any previously verified matching copy
may supply causal evidence. Unavailable evidence is never declared valid.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import sqlite3

from .model_validation import REPLAY_RULE_VERSION


LEGACY_RULE_VERSION='legacy_due_received_window_without_received_ge_exit_ts'


def _finite(value):
    return type(value) in (int,float) and math.isfinite(value)


def _stats(outcomes):
    counts=Counter(outcomes);n=counts['WIN']+counts['LOSS']
    return dict(n=n,wins=counts['WIN'],losses=counts['LOSS'],win_rate=counts['WIN']/n if n else None)


def _sha256(path):
    digest=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):digest.update(chunk)
    return digest.hexdigest()


def causal_evidence(evidence,due,cutoff,*,timestamp_key='settlement_ts',received_key='settlement_received'):
    """Return PASS/EXCLUDED/UNKNOWN for the fixed first settlement observation."""
    if not isinstance(evidence,dict):return 'UNKNOWN','MISSING_SETTLEMENT_EVIDENCE'
    ts,received=evidence.get(timestamp_key),evidence.get(received_key)
    if not all(_finite(value) for value in (due,cutoff,ts,received)):
        return 'UNKNOWN','MISSING_OR_NONFINITE_SETTLEMENT_EVIDENCE'
    if not due<=ts<=min(cutoff,due+5):
        return 'EXCLUDED','SETTLEMENT_TIMESTAMP_OUTSIDE_ORIGINAL_WINDOW'
    if received<ts:
        return 'EXCLUDED','SETTLEMENT_RECEIVED_BEFORE_QUOTE'
    if received>min(cutoff,due+5):
        return 'EXCLUDED','SETTLEMENT_NOT_RECEIVED_WITHIN_ORIGINAL_WINDOW'
    return 'PASS','CAUSAL_SETTLEMENT_EVIDENCE'


def _states(cohort):
    return {key:dict(causal=0,excluded=0,unknown=0,reasons=Counter(),copies=0) for key in cohort}


def _add(state,status,reason,counts):
    state['copies']+=1
    state[{'PASS':'causal','EXCLUDED':'excluded','UNKNOWN':'unknown'}[status]]+=1
    state['reasons'][reason]+=1;counts[status]+=1


def _partition(cohort,states):
    retained=[];removed=[];unknown=[]
    for key,row in cohort.items():
        state=states[key]
        if state['causal']:
            retained.append(row['verified_outcome']);continue
        if not state['copies']:
            state['unknown']=1;state['reasons']['NO_ORIGINAL_VERIFIED_OCCURRENCE']=1
        item=dict(row,status='UNKNOWN_EVIDENCE' if state['unknown'] else 'EXCLUDED_CAUSAL_CLOCK',
                  reason_counts=dict(state['reasons']),original_verified_copies=state['copies'])
        (unknown if state['unknown'] else removed).append(item)
    order=lambda row:(row['created'],row['asset'],row['key_id'])
    return retained,sorted(removed,key=order),sorted(unknown,key=order)


def _price_stats(outcomes):
    counts=Counter(outcomes);directional=counts['WIN']+counts['LOSS']
    return dict(n=sum(counts.values()),wins=counts['WIN'],losses=counts['LOSS'],ties=counts['TIE'],
                directional_n=directional,win_rate=counts['WIN']/directional if directional else None,
                win_rate_denominator='WIN+LOSS; ties remain in the population')


def build_causal_delta(coverage_path):
    path=Path(coverage_path).resolve()
    if path.name.endswith('.tmp'):
        raise ValueError('Wait for the final frozen coverage export')
    before=path.stat()
    db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=5)
    db.row_factory=sqlite3.Row
    try:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        metadata={row['key']:json.loads(row['value']) for row in db.execute('SELECT key,value FROM metadata')}
        stamp=datetime.fromisoformat(metadata['original_at_utc'].replace('Z','+00:00'))
        if stamp.tzinfo is None or metadata.get('all_expected_totals_match') is not True:
            raise ValueError('A reconciled export with the original explicit cutoff is required')
        cutoff=stamp.timestamp()
        cohort={row['key_id']:dict(row) for row in db.execute('''SELECT key_id,asset,created,due,verified_outcome
            FROM forecasts WHERE independent_verified=1''')}
        expected=metadata.get('expected_totals',{}).get('verified')
        if expected is not None and expected!=len(cohort):
            raise ValueError('Frozen verified population does not reconcile')
        if any(row['verified_outcome'] not in ('WIN','LOSS') for row in cohort.values()):
            raise ValueError('Original directional cohort has an invalid outcome')
        forecast_columns={row[1] for row in db.execute('PRAGMA table_info(forecasts)')}
        price_available={'label_independent_verified','price_verified_outcome'}<=forecast_columns
        price_cohort=({row['key_id']:dict(row) for row in db.execute('''SELECT key_id,asset,created,due,
            price_verified_outcome AS verified_outcome FROM forecasts WHERE label_independent_verified=1''')}
            if price_available else {})
        price_expected=metadata.get('price_label_independently_verified_count')
        if price_available and price_expected is not None and price_expected!=len(price_cohort):
            raise ValueError('Frozen price-label population does not reconcile')
        if any(row['verified_outcome'] not in ('WIN','LOSS','TIE') for row in price_cohort.values()):
            raise ValueError('Original price-label population has an invalid outcome')
        per_key,price_per_key=_states(cohort),_states(price_cohort)
        copy_counts,price_copy_counts=Counter(),Counter()
        where='f.independent_verified=1'+(' OR f.label_independent_verified=1' if price_available else '')
        for row in db.execute('''SELECT o.key_id,o.independent_verified,o.verified_outcome,o.evidence_json
            FROM occurrences o JOIN forecasts f ON f.key_id=o.key_id WHERE '''+where):
            key=row['key_id']
            try:evidence=json.loads(row['evidence_json'])
            except (ValueError,TypeError):evidence=None
            if key in cohort and row['independent_verified']==1:
                if row['verified_outcome']!=cohort[key]['verified_outcome']:
                    status,reason='UNKNOWN','ORIGINAL_VERIFIED_OUTCOME_COPY_CONFLICT'
                else:
                    status,reason=causal_evidence(evidence,cohort[key]['due'],cutoff)
                _add(per_key[key],status,reason,copy_counts)
            if key in price_cohort and isinstance(evidence,dict) and evidence.get('label_independent_verified') is True:
                if evidence.get('price_verified_outcome')!=price_cohort[key]['verified_outcome']:
                    status,reason='UNKNOWN','ORIGINAL_PRICE_LABEL_OUTCOME_COPY_CONFLICT'
                else:
                    status,reason=causal_evidence(evidence,price_cohort[key]['due'],cutoff,
                        timestamp_key='price_settlement_ts',received_key='price_settlement_received')
                _add(price_per_key[key],status,reason,price_copy_counts)
        retained,removed,unknown=_partition(cohort,per_key)
        price_retained,price_removed,price_unknown=_partition(price_cohort,price_per_key)
        old=_stats(row['verified_outcome'] for row in cohort.values());new=_stats(retained)
        price_old=_price_stats(row['verified_outcome'] for row in price_cohort.values());price_new=_price_stats(price_retained)
        if old['n']!=new['n']+len(removed)+len(unknown):
            raise AssertionError('Causal delta partition does not balance')
        result=dict(schema_version=1,mode='FROZEN_EXPORT_SCORING_DELTA_ONLY',
            legacy_rule_version=LEGACY_RULE_VERSION,replay_rule_version=REPLAY_RULE_VERSION,
            original_cutoff_utc=metadata['original_at_utc'],coverage_path=str(path),
            original_audit_sha256=metadata.get('original_audit_sha256'),
            legacy_run_code_sha256=metadata.get('run_code_sha256'),
            fixed_model_validation_sha256=_sha256(Path(__file__).with_name('model_validation.py')),
            original_unique_verified=old,causal_unique_verified=new,
            removed_due_to_causal_clock=len(removed),unresolved_evidence=len(unknown),
            removed_keys=removed,unresolved_keys=unknown,
            original_verified_copy_assessments=dict(copy_counts),
            price_label_delta=dict(available=price_available,original_unique_verified=price_old,
                causal_unique_verified=price_new,removed_due_to_causal_clock=len(price_removed),
                unresolved_evidence=len(price_unknown),removed_keys=price_removed,unresolved_keys=price_unknown,
                original_verified_copy_assessments=dict(price_copy_counts),new_keys_admitted=0,
                partition_reconciles=price_old['n']==price_new['n']+len(price_removed)+len(price_unknown)),
            new_keys_admitted=0,partition_reconciles=True,profit_metrics=None,
            interpretation='Scoring integrity correction only; model parameters, strategy and original population are unchanged.',
            limitations=[
                'The coverage export reconstructed sources at the original cutoff; it is not a bit-exact historical database snapshot.',
                'Any originally verified matching duplicate may prove a retained key; the chosen forecast row alone is insufficient.',
                'Missing evidence is unresolved and excluded from the causally confirmed population, not assumed valid.',
                'This is not a new backtest, parameter search or evidence of live profitability.',
            ])
    finally:
        db.rollback();db.close()
    result['coverage_sha256']=_sha256(path)
    after=path.stat()
    if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):
        raise ValueError('Coverage export changed while calculating the scoring delta')
    return result


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('coverage',type=Path)
    parser.add_argument('--output',required=True,type=Path)
    args=parser.parse_args(argv)
    if args.output.exists():raise FileExistsError('Scoring delta artifacts are not overwritten')
    report=build_causal_delta(args.coverage)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(report,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
    print(json.dumps({key:report[key] for key in ('original_unique_verified','causal_unique_verified',
        'removed_due_to_causal_clock','unresolved_evidence','new_keys_admitted')},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
