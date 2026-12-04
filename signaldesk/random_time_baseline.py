"""Offline random-entry-minute diagnostic on a causally observed common cohort.

Targets are drawn before quote/outcome queries. This is a historical diagnostic
within observed asset/source intervals, not an OOS test or a trading strategy.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left,bisect_right
from collections import Counter,defaultdict
from datetime import datetime,timezone
import hashlib
import json
import math
from pathlib import Path
import random
import sqlite3
import time

from .audit_metrics import block_interval,fixed_expiry_outcome,return_summary,unit_return
from .model_validation import MODEL,MODEL_PARAMETERS,PARAMETERS_HASH


SEED = 20261128
MINUTE_OFFSET = 5
STRATEGIES = ('sma3_10','seeded_random_direction','previous_closed_candle')


def _finite(value):
    return type(value) in (int,float) and math.isfinite(value)


def _file_sha256(path):
    value=hashlib.sha256()
    with Path(path).open('rb') as source:
        for chunk in iter(lambda:source.read(1024*1024),b''):value.update(chunk)
    return value.hexdigest()


def _seed(seed,*parts):
    value=json.dumps([seed,*parts],ensure_ascii=False,separators=(',',':')).encode()
    return int.from_bytes(hashlib.sha256(value).digest()[:16],'big')


def random_direction(asset,source,created,seed=SEED):
    return 'call' if _seed(seed,asset,source,created,'direction')&1 else 'put'


def plan_targets(groups,as_of,*,seed=SEED,max_per_group=None):
    """Uniform unique minute-grid draws; no outcome/quote data is accepted here."""
    if not _finite(as_of) or type(seed) is not int or (max_per_group is not None and (type(max_per_group) is not int or max_per_group<1)):
        raise ValueError('Finite as-of, integer seed and a positive optional cap are required')
    targets=[];frames=[]
    for group in sorted(groups,key=lambda g:(g['source'],g['asset'])):
        first,last,n=group['first_created'],group['last_created'],group['verified_n']
        if (not _finite(first) or not _finite(last) or first>last or type(n) is not int or n<1):
            raise ValueError('Invalid historical group frame')
        begin=int(first//60);end=min(int(last//60),math.floor((as_of-MINUTE_OFFSET-60-5)/60))
        size=max(0,end-begin+1);count=min(n,size,max_per_group if max_per_group is not None else n)
        chosen=sorted(random.Random(_seed(seed,group['source'],group['asset'],'entry_minutes')).sample(range(begin,end+1),count)) if count else []
        frames.append(dict(group,frame_minutes=size,selected=count,frame_census=bool(size and count==size),
                           first_grid_target=begin*60+MINUTE_OFFSET if size else None,
                           last_grid_target=end*60+MINUTE_OFFSET if size else None))
        for minute in chosen:
            created=minute*60+MINUTE_OFFSET
            targets.append(dict(source=group['source'],asset=group['asset'],created=created,due=created+60,
                random_direction=random_direction(group['asset'],group['source'],created,seed)))
    payload=json.dumps([(r['source'],r['asset'],r['created']) for r in targets],ensure_ascii=False,separators=(',',':')).encode()
    return dict(targets=targets,frames=frames,selection_sha256=hashlib.sha256(payload).hexdigest())


def resolve_source(label,available_sources=()):
    """Avoid extracting backups; a unique named original can substitute explicitly."""
    if '::' not in label:
        path=Path(label)
        return (path.resolve(),False,None) if path.is_file() else (None,False,'MISSING_SOURCE')
    member=label.split('::',1)[1].replace('\\','/')
    parent=Path(member).parent.name
    originals={Path(value).resolve() for value in available_sources if '::' not in value
               and Path(value).is_file() and Path(value).parent.name==parent}
    if len(originals)==1:return next(iter(originals)),True,None
    return None,False,'UNSUPPORTED_ARCHIVE_NO_UNIQUE_ORIGINAL'


def _load_quotes(db,asset,start,end,as_of):
    raw=db.execute("SELECT ts,price,received FROM temp.audit_quotes WHERE asset=? AND ts BETWEEN ? AND ? ORDER BY ts",
                   (asset,start,min(end,as_of))).fetchall()
    valid=[];invalid=bad_clock=0;fingerprint=hashlib.sha256()
    for row in raw:
        if not all(_finite(value) for value in row[:2]) or row[1]<=0:
            invalid+=1;continue
        # A late/unknown receipt must remain visible: settlement freezes the
        # first finite positive price, then checks its causal clock.
        receipt=float(row[2]) if _finite(row[2]) else None
        point=(float(row[0]),float(row[1]),receipt);valid.append(point)
        if receipt is None or not point[0]<=receipt<=as_of or receipt-point[0]>5:bad_clock+=1
        fingerprint.update(json.dumps(point,separators=(',',':'),allow_nan=False).encode()+b'\n')
    return valid,dict(stream_rows_read=len(raw),stream_rows_valid=len(valid),stream_rows_excluded=invalid,
                      finite_price_rows_with_bad_clock=bad_clock,selected_quote_sha256=fingerprint.hexdigest())


def prepare_quote_cache(db,start,end,as_of,assets):
    """One sequential main read; all indexes and copies live in SQLite TEMP.

    The caller opens main with URI mode=ro. query_only is temporarily off solely
    to permit TEMP creation; readonly main remains enforced by SQLite itself.
    No receipt predicate is applied before the first-exit candidate is frozen.
    """
    symbols=sorted(set(assets));parameters=[start,min(end,as_of),*symbols]
    placeholders=','.join('?' for _ in symbols)
    selection="SELECT asset,ts,price,kind,received FROM main.quotes NOT INDEXED WHERE kind='stream' AND ts BETWEEN ? AND ?"
    if symbols:selection+=' AND asset IN ('+placeholders+')'
    plan=[row[3] for row in db.execute('EXPLAIN QUERY PLAN '+selection,parameters)]
    begun=time.monotonic()
    db.execute('PRAGMA temp_store=FILE')
    db.execute('PRAGMA query_only=OFF')
    db.execute('CREATE TEMP TABLE audit_quotes AS '+selection,parameters)
    db.execute('CREATE INDEX temp.audit_quotes_asset_ts ON audit_quotes(asset,ts,price,received)')
    db.execute('PRAGMA query_only=ON')
    lookup=[row[3] for row in db.execute('''EXPLAIN QUERY PLAN SELECT ts,price,received
        FROM temp.audit_quotes WHERE asset=? AND ts BETWEEN ? AND ? ORDER BY ts''',
        (symbols[0] if symbols else '',start,min(end,as_of)))]
    return dict(main_scan_plan=plan,lookup_plan=lookup,cache_rows=db.execute('SELECT COUNT(*) FROM temp.audit_quotes').fetchone()[0],
                cache_build_seconds=time.monotonic()-begun,temp_only=True,query_only_after=db.execute('PRAGMA query_only').fetchone()[0])


def _bars(quotes):
    groups=defaultdict(list)
    for point in quotes:
        if _finite(point[2]) and point[0]<=point[2]<=point[0]+5:
            groups[int(point[0]//60)*60].append(point)
    result={}
    for minute,rows in groups.items():
        result[minute]=dict(o=rows[0][1],c=rows[-1][1],first=rows[0][0],last=rows[-1][0],n=len(rows),
                            known_at=max(row[2] for row in rows),
                            complete=len(rows)>=2 and rows[0][0]<=minute+10 and rows[-1][0]>=minute+50)
    return result


def score_targets(targets,quotes,as_of):
    """Apply formation/settlement guards without resampling failed targets."""
    times=[row[0] for row in quotes];bars=_bars(quotes);rows=[];statuses=Counter();details=[]
    for target in targets:
        created,due=target['created'],target['due'];minute=int(created//60)*60
        index=bisect_right(times,created)-1;entry=None
        while index>=0 and times[index]>=created-5:
            if _finite(quotes[index][2]) and quotes[index][0]<=quotes[index][2]<=created and quotes[index][2]-quotes[index][0]<=5:
                entry=quotes[index];break
            index-=1
        reason=None
        if entry is None:reason='NO_ENTRY'
        prior=[bars.get(minute-offset*60) for offset in range(1,11)]
        if reason is None and any(bar is None or not bar['complete'] or bar['known_at']>created for bar in prior):
            reason='NO_COMPLETE_PRIOR_STREAM_HISTORY'
        short=long=None;direction=None;previous=None
        if reason is None:
            closes=[bar['c'] for bar in prior];short=sum(closes[:3])/3;long=sum(closes)/10
            if not _finite(short) or not _finite(long):reason='NONFINITE_SMA'
            elif abs(short-long)/long<.000001:reason='NEAR_FLAT_SMA'
            else:direction='call' if short>long else 'put'
            previous='call' if prior[0]['c']>prior[0]['o'] else 'put' if prior[0]['c']<prior[0]['o'] else None
            if reason is None and previous is None:reason='PREVIOUS_CANDLE_DOJI'
        exit_quote=None
        if reason is None:
            cursor=bisect_left(times,due)
            if cursor<len(quotes) and quotes[cursor][0]<=due+5:
                candidate=quotes[cursor]
                if _finite(candidate[2]) and due<=candidate[0]<=candidate[2]<=min(as_of,due+5):exit_quote=candidate
            if exit_quote is None:reason='NO_CAUSAL_EXIT'
        if reason:
            statuses[reason]+=1;details.append(dict(target,status=reason));continue
        directions=dict(sma3_10=direction,seeded_random_direction=target['random_direction'],previous_closed_candle=previous)
        outcomes={name:fixed_expiry_outcome(entry[1],exit_quote[1],value) for name,value in directions.items()}
        returns={name:unit_return(outcome,.92) for name,outcome in outcomes.items()}
        status='COMMON_TIE_RETAINED' if entry[1]==exit_quote[1] else 'COMMON_VALID_WINLOSS'
        statuses[status]+=1
        rows.append(dict(target,entry_ts=entry[0],entry_received=entry[2],entry=entry[1],exit_ts=exit_quote[0],
            exit_received=exit_quote[2],exit=exit_quote[1],directions=directions,outcomes=outcomes,returns_92=returns,
            paired_sma_minus_random=returns['sma3_10']-returns['seeded_random_direction'],
            paired_sma_minus_previous=returns['sma3_10']-returns['previous_closed_candle'],status=status))
    return dict(rows=rows,status_counts=dict(statuses),rejected_samples=details)


def _metrics(rows):
    ordered=sorted(rows,key=lambda r:(r['created'],r['asset'],r['source']))
    result={}
    for name in STRATEGIES:
        summary=return_summary(row['returns_92'][name] for row in ordered)
        summary['outcomes']=dict(Counter(row['outcomes'][name] for row in ordered))
        summary['hour_block_mean_r_interval']=block_interval(ordered,lambda row:row['returns_92'][name])
        summary['hour_block_mean_r_interval']['selection_scope']='random_entry_minute_common_historical_targets_not_out_of_sample'
        result[name]=summary
    result['paired_differences']={name:dict(return_summary(row[name] for row in ordered),
        hour_block_mean_r_interval=block_interval(ordered,lambda row:row[name]))
        for name in ('paired_sma_minus_random','paired_sma_minus_previous')}
    for item in result['paired_differences'].values():
        item['hour_block_mean_r_interval']['selection_scope']='paired_random_entry_minute_historical_targets_not_out_of_sample'
    return result


def build_random_time_baseline(records_path,*,as_of=None,seed=SEED,max_per_group=None,available_sources=(),progress=None,max_runtime_seconds=600):
    if not _finite(max_runtime_seconds) or max_runtime_seconds<=0:raise ValueError('Positive runtime budget required')
    started=time.monotonic();deadline=started+max_runtime_seconds
    records_path=Path(records_path).resolve();records_hash=_file_sha256(records_path)
    records=sqlite3.connect(records_path.as_uri()+'?mode=ro',uri=True,timeout=2)
    try:
        records.execute('PRAGMA query_only=ON')
        metadata={key:json.loads(value) for key,value in records.execute('SELECT key,value FROM metadata')}
        original=metadata['original_at_utc'];cutoff=datetime.fromisoformat(original.replace('Z','+00:00')).timestamp()
        as_of=cutoff if as_of is None else as_of
        if not _finite(as_of):raise ValueError('Finite report time required')
        group_rows=records.execute('''SELECT asset,COALESCE(verified_source,source),MIN(created),MAX(created),COUNT(*)
            FROM forecasts WHERE independent_verified=1 AND created<=? AND due<=?
            GROUP BY asset,COALESCE(verified_source,source)''',(as_of,as_of)).fetchall()
        groups=[dict(asset=a,source=s,first_created=f,last_created=l,verified_n=n) for a,s,f,l,n in group_rows]
    finally:records.close()
    plan=plan_targets(groups,as_of,seed=seed,max_per_group=max_per_group)
    # Selection is now frozen. No quote or exit was read when the grid was drawn.
    grouped=defaultdict(list)
    for target in plan['targets']:grouped[(target['source'],target['asset'])].append(target)
    output=[];rejected=[];statuses=Counter();source_audits=[];cache_audits=[];seen=set();jobs=defaultdict(list)
    originals=list(available_sources)+[group['source'] for group in groups if '::' not in group['source']]
    for (label,asset),targets in sorted(grouped.items()):
        path,alias,error=resolve_source(label,originals)
        if error:
            statuses[error]+=len(targets);rejected.extend(dict(row,status=error) for row in targets);continue
        unique=[]
        for target in targets:
            key=(asset,target['created'])
            if key in seen:
                statuses['DUPLICATE_SELECTED_TARGET']+=1;rejected.append(dict(target,status='DUPLICATE_SELECTED_TARGET'))
            else:seen.add(key);unique.append(target)
        if unique:jobs[path].append((label,asset,alias,unique))
    done=0
    for source_number,(path,source_jobs) in enumerate(sorted(jobs.items(),key=lambda item:str(item[0])),1):
        before=path.stat();source_db=None;completed=set()
        all_targets=[row for _,_,_,targets in source_jobs for row in targets]
        if time.monotonic()>=deadline:
            for label,asset,alias,targets in source_jobs:
                statuses['RUNTIME_BUDGET_EXCEEDED']+=len(targets)
                rejected.extend(dict(row,status='RUNTIME_BUDGET_EXCEEDED') for row in targets)
            continue
        try:
            source_db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)
            source_db.set_progress_handler(lambda:int(time.monotonic()>=deadline),100000)
            if progress:progress(dict(phase='sequential_temp_cache',source=source_number,sources=len(jobs)))
            cache=prepare_quote_cache(source_db,min(r['created'] for r in all_targets)-605,
                max(r['created'] for r in all_targets)+65,as_of,[asset for _,asset,_,_ in source_jobs])
            cache_audits.append(dict(resolved_path=str(path),**cache))
            for job_number,(label,asset,alias,targets) in enumerate(source_jobs):
                if time.monotonic()>=deadline:raise TimeoutError('runtime budget reached')
                quotes,quote_metadata=_load_quotes(source_db,asset,min(row['created'] for row in targets)-605,
                    max(row['created'] for row in targets)+65,as_of)
                scored=score_targets(targets,quotes,as_of)
                output.extend(scored['rows']);rejected.extend(scored['rejected_samples']);statuses.update(scored['status_counts'])
                completed.add(job_number);done+=1
                after=path.stat()
                source_audits.append(dict(source=label,resolved_path=str(path),asset=asset,original_alias_used=alias,
                    source_size_before=before.st_size,source_size_after=after.st_size,
                    source_mtime_before=before.st_mtime_ns,source_mtime_after=after.st_mtime_ns,
                    source_changed_during_read=(before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns),**quote_metadata))
                if progress:progress(dict(phase='random_time_baseline',group=done,groups=len(grouped),common=len(output)))
        except (sqlite3.Error,OSError,TimeoutError):
            reason='RUNTIME_BUDGET_EXCEEDED' if time.monotonic()>=deadline else 'SOURCE_UNAVAILABLE_OR_UNSUPPORTED'
            for job_number,(_,_,_,targets) in enumerate(source_jobs):
                if job_number in completed:continue
                statuses[reason]+=len(targets);rejected.extend(dict(row,status=reason) for row in targets)
        finally:
            if source_db is not None:source_db.close()
    report=dict(schema_version=1,diagnostic='random_entry_minute_common_cohort',generated_at_utc=datetime.now(timezone.utc).isoformat(),
        records_path=str(records_path),records_sha256=records_hash,original_audit_as_of=original,as_of=as_of,
        seed=seed,entry_grid_offset_seconds=MINUTE_OFFSET,model=MODEL,parameters_hash=PARAMETERS_HASH,
        max_per_asset_source=max_per_group,
        model_parameters=MODEL_PARAMETERS,payout_scenario=.92,historical_payouts_used=False,
        selection_sha256=plan['selection_sha256'],frames=plan['frames'],planned_targets=len(plan['targets']),
        common_targets=len(output),status_counts=dict(statuses),selection_reconciles=sum(statuses.values())==len(plan['targets']),
        metrics=_metrics(output),source_audits=source_audits,temp_cache_audits=cache_audits,rows=output,rejected_samples=rejected,
        runtime_seconds=time.monotonic()-started,max_runtime_seconds=max_runtime_seconds,
        runtime_budget_exceeded=bool(statuses.get('RUNTIME_BUDGET_EXCEEDED')),
        limitations=[
            'Рандомизируются минуты входа на заранее выбранной сетке minute+5, а не только направления прежних прогнозов.',
            'Рамка — исторически наблюдённые интервалы тех же активов/источников; это не вся торговая сессия и не выборка всего рынка.',
            'Если выбраны все минуты рамки, это полный обход сетки, а не случайное подмножество.',
            'Неудачные цели из-за пропуска цен, истории, плоской SMA или отсутствия выхода не заменяются новыми.',
            'Все три направления оцениваются только на общем пригодном наборе; ничьи сохранены с нулевым возвратом.',
            'Выплата92% одинакова для сценария; исторические выплаты и фактическая денежная прибыль не восстановлены.',
            'Сеточный вход+5с отличается от реального времени формирования старых прогнозов; это сравнение правил на новых одинаковых целях.',
            'Часовой bootstrap сохраняет совместность разных активов внутри часа, но независимость часов не доказана.',
            'Сравнение выполнено после наблюдения истории; out-of-sample и перспективное преимущество не установлены.',
            'Архивы без единственного доступного оригинала пропускаются; подстановка оригинала отмечается без доказательства его побайтовой идентичности архиву.',
        ])
    if _file_sha256(records_path)!=records_hash:raise ValueError('Derived records changed during baseline computation')
    return report


def render_report(report):
    def fmt(value,places=6):return f'{value:.{places}f}' if _finite(value) else 'н/д'
    titles=dict(sma3_10='SMA3/10',seeded_random_direction='Случайное направление',previous_closed_candle='Направление предыдущей свечи')
    lines=['# Случайные моменты входа: общий исторический набор','',
        f"Срез: {report['original_audit_as_of']}; seed {report['seed']}; сетка minute+5 секунд.",
        'Дополнительный предел на пару актив/источник: '+str(report.get('max_per_asset_source') or 'не задан')+'.',
        f"Выбрано целей до чтения исходов: {report['planned_targets']}; общий пригодный набор: {report['common_targets']}.",
        'Счётчики: '+json.dumps(report['status_counts'],ensure_ascii=False)+'.','',
        '| Правило | N | Средний сценарный R | PF | Суммарная просадка R |',
        '| --- | ---: | ---: | ---: | ---: |']
    for strategy in STRATEGIES:
        row=report['metrics'][strategy]
        lines.append('| '+titles[strategy]+' | '+str(row['n'])+' | '+fmt(row['mean_r'])+' | '+fmt(row['profit_factor'],4)+' | '+fmt(row['max_drawdown_additive_r'],2)+' |')
    difference=report['metrics']['paired_differences']['paired_sma_minus_random']
    interval=difference['hour_block_mean_r_interval'];low,high=interval.get('lower'),interval.get('upper')
    lines += ['', 'Парная разница SMA − случайное направление: '+fmt(difference['mean_r'])+
              'R; приближённый 95% часовой интервал ['+fmt(low)+'; '+fmt(high)+']R.']
    if _finite(low) and _finite(high) and low<=0<=high:
        lines += ['Интервал включает ноль: различие не установлено этой исторической диагностикой.']
    lines += ['', 'R здесь — единица ставки бинарного опциона (+0,92/−1; ничья0), не ATR/SL-риск.',
              'Парные разности и часовые приближённые интервалы сохранены в JSON.','', '## Ограничения','']
    lines += ['- '+value for value in report['limitations']]
    return '\n'.join(lines)+'\n'


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--records',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--seed',type=int,default=SEED);parser.add_argument('--max-per-group',type=int)
    parser.add_argument('--max-runtime-seconds',type=float,default=600)
    parser.add_argument('--sources-audit',type=Path);args=parser.parse_args(argv)
    available=[]
    if args.sources_audit:
        available=[row['source'] for row in json.loads(args.sources_audit.read_text(encoding='utf-8-sig')).get('datasets',[])]
    result=build_random_time_baseline(args.records,seed=args.seed,max_per_group=args.max_per_group,available_sources=available,max_runtime_seconds=args.max_runtime_seconds,
        progress=lambda event:print(json.dumps(event),flush=True))
    args.output.mkdir(parents=True,exist_ok=True)
    (args.output/'random_time_baseline.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
    (args.output/'random_time_baseline.md').write_text(render_report(result),encoding='utf-8')
    print(json.dumps(dict(common=result['common_targets'],planned=result['planned_targets'],status_counts=result['status_counts'])))
    return 0


if __name__=='__main__':raise SystemExit(main())
