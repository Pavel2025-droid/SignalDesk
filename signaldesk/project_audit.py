"""Offline, read-only data audit; source ledgers and archive files stay unchanged."""
from __future__ import annotations

import argparse
from collections import Counter,defaultdict
from contextlib import contextmanager
from datetime import datetime,timezone,timedelta
import json
import math
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile
import time
import zipfile

from .model_validation import columns,replay_predictions,number,wilson_lower


MOSCOW=timezone(timedelta(hours=3))


@contextmanager
def open_readonly(path):
    db=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=5)
    try:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        yield db
    finally:
        db.rollback();db.close()


def _stats(rows):
    n=len(rows);wins=sum(r['verified_outcome']=='WIN' for r in rows)
    return dict(n=n,wins=wins,win_rate=wins/n if n else None,wilson_lower=wilson_lower(wins,n),
                prediction_profit=None,historical_payouts_available=False)


def _key(row):
    return tuple(row.get(k) for k in ('asset','model','created','due','entry_ts','entry','direction'))


def _dataset(db,label,now,maximum):
    tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    result=dict(source=label,tables=sorted(tables),quotes={},stream_gaps={},prediction_count=0,
        orders={},risk_journal_present=bool(tables&{'risk_state','risk_limits','risk_decisions','execution_guard_state'}))
    if 'quotes' in tables and {'asset','ts','kind','received'}<=columns(db,'quotes'):
        result['quotes']={str(kind):n for kind,n in db.execute('SELECT kind,COUNT(*) FROM quotes GROUP BY kind')}
        result['quote_time_range']=db.execute('SELECT MIN(ts),MAX(ts) FROM quotes').fetchone()
        result['quote_age_seconds']=now-result['quote_time_range'][1] if result['quote_time_range'][1] is not None else None
        result['stream_gaps']={asset:dict(missing_minutes=n,longest_gap_minutes=longest) for asset,n,longest in db.execute('''
            WITH minutes AS (SELECT DISTINCT asset,CAST(ts/60 AS INTEGER) AS minute FROM quotes WHERE kind='stream'),
            gaps AS (SELECT asset,minute-LAG(minute) OVER(PARTITION BY asset ORDER BY minute)-1 AS gap FROM minutes)
            SELECT asset,SUM(CASE WHEN gap>0 THEN gap ELSE 0 END),MAX(CASE WHEN gap>0 THEN gap ELSE 0 END)
                FROM gaps GROUP BY asset''')}
        result['stream_lag']={str(label):n for label,n in db.execute('''SELECT CASE
            WHEN received IS NULL THEN 'unknown' WHEN received<ts THEN 'negative'
            WHEN received-ts>5 THEN 'over_5s' ELSE 'within_5s' END,COUNT(*)
            FROM quotes WHERE kind='stream' GROUP BY 1''')}
    replay=replay_predictions(db,now,window_seconds=7*86400,max_predictions=maximum)
    result.update(prediction_replay={k:v for k,v in replay.items() if k not in ('records','rejections')},verified=_stats(replay['records']))
    raw=[]
    if {'asset','model','created','due','entry_ts','entry','direction','status','outcome'}<=columns(db,'predictions'):
        result['prediction_count']=db.execute('SELECT COUNT(*) FROM predictions').fetchone()[0]
        fields=['asset','model','created','due','entry_ts','entry','direction','status','outcome']
        args=[now-7*86400,now]
        sql='SELECT '+','.join(fields)+' FROM predictions WHERE created BETWEEN ? AND ? ORDER BY created DESC,asset,model'
        if maximum is not None:sql+=' LIMIT ?';args.append(maximum)
        raw=[dict(zip(fields,row)) for row in db.execute(sql,args)]
    orders=[]
    if 'demo_orders' in tables:
        fields=[k for k in ('request_id','asset','direction','amount','created','horizon','status','broker_id','profit','closed','payout') if k in columns(db,'demo_orders')]
        orders=[dict(zip(fields,row)) for row in db.execute('SELECT '+','.join(fields)+' FROM demo_orders')]
        result['orders']['status_counts']=dict(Counter(row.get('status','unknown') for row in orders))
        closed=[r for r in orders if r.get('status')=='CLOSED' and number(r.get('profit')) is not None]
        result['orders']['recorded_closed_profit']=sum(r['profit'] for r in closed)
        result['orders']['profit_scope']='recorded_broker_demo_results_only_not_recomputed_prediction_profit'
        payouts=[r['payout'] for r in orders if number(r.get('payout')) is not None]
        result['orders']['min_recorded_order_payout']=min(payouts) if payouts else None
        result['orders']['pending_or_unknown']=sum(r.get('status') in ('INTENT','OPEN','UNKNOWN') for r in orders)
        if 'staking_orders' in tables:
            registered={r[0] for r in db.execute('SELECT request_id FROM staking_orders')}
            result['orders']['without_staking_registration']=sum(r.get('request_id') not in registered for r in orders)
            result['orders']['coupling_note']='Fixed-stake historical orders may legitimately lack progressive registration.'
        else:
            result['orders']['staking_journal_present']=False
    if 'asset_payout_events' in tables and 'payout' in columns(db,'asset_payout_events'):
        result['observed_payout_range']=db.execute('SELECT MIN(payout),MAX(payout) FROM asset_payout_events WHERE payout IS NOT NULL').fetchone()
    result['risk_limit_evidence']='journal_present_inspection_required' if result['risk_journal_present'] else 'no_persisted_cash_risk_limits_found'
    return result,replay['records'],raw,orders


def audit_paths(paths,now=None,max_predictions_per_dataset=20000):
    now=time.time() if now is None else now
    if number(now) is None:raise ValueError('Finite audit timestamp required')
    report=dict(at_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),mode='READ_ONLY_OFFLINE_AUDIT',
        window_seconds=7*86400,prediction_limit_per_dataset=max_predictions_per_dataset,datasets=[],skipped=[],
        limitations=[
            'Разделение старой истории по времени — диагностика после наблюдения данных, а не заранее зарегистрированный эксперимент.',
            'Прибыль прогнозов не рассчитывается без исторической выплаты. Текущая выплата не подставляется вместо неё.',
            'Прибыль старых заявок взята из DEMO-журнала; сверка с деньгами реального счёта не выполняется.',
            'Параметры модели на этой истории не подбирались и не улучшались.',
            'Архивные базы проверяются как SQLite-снимки. Если WAL не попал в архив, незавершённые записи могут отсутствовать.',
            'Доля верных прогнозов и интервал Wilson не являются вероятностью следующей сделки; зависимость результатов по времени не исключена.',
        ])
    files=[];seen_paths=set()
    for item in map(Path,paths):
        candidates=sorted(item.rglob('analysis.sqlite3')) if item.is_dir() else [item]
        for candidate in candidates:
            resolved=candidate.resolve()
            if resolved not in seen_paths:seen_paths.add(resolved);files.append(candidate)
    verified={};verified_conflicts=set();all_predictions={};all_orders={};duplicates=conflicts=order_duplicates=order_conflicts=0
    session_stats={}

    def inspect(path,label):
        nonlocal duplicates,conflicts,order_duplicates,order_conflicts
        try:
            with open_readonly(path) as db:
                result,records,raw,orders=_dataset(db,label,now,max_predictions_per_dataset)
        except (sqlite3.Error,OSError,ValueError) as error:
            report['skipped'].append(dict(source=label,reason=type(error).__name__))
            return
        report['datasets'].append(result);session_stats[label]=result['verified']
        for row in raw:
            key=_key(row)
            previous=all_predictions.get(key)
            if previous:
                duplicates+=1
                if (previous['status'],previous['outcome'])!=(row['status'],row['outcome']):conflicts+=1
            else:all_predictions[key]=row
        for row in records:
            key=_key(row)
            if key in verified and verified[key]['verified_outcome']!=row['verified_outcome']:
                verified_conflicts.add(key)
            verified.setdefault(key,row)
        for row in orders:
            key=('broker',str(row['broker_id'])) if row.get('broker_id') is not None else tuple(row.get(k) for k in ('request_id','asset','created','direction','amount'))
            previous=all_orders.get(key)
            if previous:
                order_duplicates+=1
                if (previous.get('status'),previous.get('profit'))!=(row.get('status'),row.get('profit')):order_conflicts+=1
                if previous.get('status')=='CLOSED' and row.get('status')=='CLOSED' and previous.get('profit')!=row.get('profit'):
                    all_orders[key]=dict(previous,status='CLOSED_CONFLICT',profit=None)
                elif previous.get('status') not in ('CLOSED','CLOSED_CONFLICT') and row.get('status')=='CLOSED':
                    all_orders[key]=row
            else:all_orders[key]=row

    for path in files:
        if path.suffix.lower()!='.zip':
            inspect(path,str(path));continue
        try:
            with zipfile.ZipFile(path) as archive,tempfile.TemporaryDirectory(prefix='signaldesk_audit_') as folder:
                names=set(archive.namelist())
                members=[i for i in archive.infolist() if Path(i.filename).name=='analysis.sqlite3' and not i.is_dir()]
                if not members:report['skipped'].append(dict(source=str(path),reason='NO_ANALYSIS_DATABASE_IN_ARCHIVE'))
                for index,member in enumerate(members):
                    label=str(path)+'::'+member.filename
                    if member.file_size>2*1024**3:
                        report['skipped'].append(dict(source=label,reason='ARCHIVE_MEMBER_OVER_2GB'));continue
                    target=Path(folder)/('snapshot_'+str(index)+'.sqlite3')
                    with archive.open(member) as original,target.open('wb') as extracted:shutil.copyfileobj(original,extracted)
                    for suffix in ('-wal','-shm'):
                        if member.filename+suffix in names:
                            auxiliary=archive.getinfo(member.filename+suffix)
                            if auxiliary.file_size>2*1024**3:
                                report['skipped'].append(dict(source=label+suffix,reason='ARCHIVE_AUXILIARY_OVER_2GB'));continue
                            with archive.open(auxiliary) as original,Path(str(target)+suffix).open('wb') as extracted:shutil.copyfileobj(original,extracted)
                    inspect(target,label)
        except (OSError,zipfile.BadZipFile,RuntimeError) as error:
            report['skipped'].append(dict(source=str(path),reason=type(error).__name__))
    records=[row for key,row in verified.items() if key not in verified_conflicts]
    raw_states=Counter((str(row.get('status')),str(row.get('outcome'))) for row in all_predictions.values())
    saved_win_loss=sum(row.get('status')=='CLOSED' and row.get('outcome') in ('WIN','LOSS')
                       for row in all_predictions.values())
    by_asset=defaultdict(list);by_day=defaultdict(list)
    for row in records:
        by_asset[row['asset']].append(row)
        by_day[datetime.fromtimestamp(row['created'],MOSCOW).strftime('%Y-%m-%d')].append(row)
    closed=[r for r in all_orders.values() if r.get('status')=='CLOSED' and number(r.get('profit')) is not None]
    report.update(unique_prediction_count=len(all_predictions),prediction_duplicate_rows=duplicates,
        unique_saved_prediction_states=[dict(status=status,outcome=outcome,count=count)
            for (status,outcome),count in sorted(raw_states.items())],
        unique_saved_closed_win_loss=saved_win_loss,
        label_scope_note='Independent replay verifies formation plus settlement; rejected rows may already have stored outcomes. Counts use first snapshot copy per natural key.',
        prediction_copy_conflicts=conflicts,verified_unique=_stats(records),
        verified_outcome_copy_conflicts=len(verified_conflicts),
        by_asset={k:_stats(v) for k,v in sorted(by_asset.items())},by_day_msk={k:_stats(v) for k,v in sorted(by_day.items())},
        by_session=session_stats,unique_order_count=len(all_orders),order_duplicate_rows=order_duplicates,
        order_copy_conflicts=order_conflicts,recorded_closed_order_profit=sum(r['profit'] for r in closed),
        recorded_order_states=dict(Counter(r.get('status','unknown') for r in all_orders.values())),
        truncated=any(d['prediction_replay']['truncated'] for d in report['datasets']))
    return report


def render_report(report):
    verified=report['verified_unique'];rate=verified['win_rate']
    lines=['# Аудит данных SignalDesk','',f"Время UTC: {report['at_utc']}",
        f"Проверено SQLite-снимков: {len(report['datasets'])}. Источников пропущено: {len(report['skipped'])}.",
        f"Уникальных прогнозов в проверенной выборке: {report['unique_prediction_count']}; повторов копий: {report['prediction_duplicate_rows']}.",
        f"Конфликтов статуса/исхода между копиями: {report['prediction_copy_conflicts']}.",
        f"Независимо подтверждено потоковыми ценами WIN/LOSS: {verified['n']}; WIN: {verified['wins']}; доля: {rate:.2%}." if rate is not None else 'Независимо подтверждённых WIN/LOSS нет.',
        f"Сохранённый CLOSED WIN/LOSS есть у {report['unique_saved_closed_win_loss']} уникальных прогнозов (первая копия)." if 'unique_saved_closed_win_loss' in report else 'Число сохранённых меток в этом старом протоколе отдельно не подсчитывалось.',
        'Независимая проверка включает историю формирования сигнала и расчёт исхода; не прошедшие её записи нельзя автоматически считать прогнозами без метки.',
        'Прибыль модельных прогнозов не вычислялась: историческая выплата у каждого прогноза неизвестна.',
        f"Уникальных демозаявок: {report['unique_order_count']}; записанная прибыль закрытых заявок: {report['recorded_closed_order_profit']:.2f} виртуальных единиц.",
        f"Результаты заявок: {json.dumps(report['recorded_order_states'],ensure_ascii=False)}.",
        f"Ограничение выборки сработало: {'ДА — полный охват не заявляется' if report['truncated'] else 'нет'}.",'',
        '## По дням МСК','', '| Дата | WIN/LOSS | WIN | Доля WIN |','|---|---:|---:|---:|']
    for day,stats in report['by_day_msk'].items():lines.append(f"| {day} | {stats['n']} | {stats['wins']} | {stats['win_rate']:.2%} |")
    lines+=['','## Источники и исключения','']
    for dataset in report['datasets']:
        gaps=sum(row['missing_minutes'] for row in dataset['stream_gaps'].values())
        risk=('сохранённый журнал найден; требуется проверка его правил' if dataset['risk_journal_present']
              else 'сохранённые денежные лимиты риска в этой базе не найдены')
        lines += [f"- {dataset['source']}",
            f"  Котировки по типу: {dataset['quotes']}; прогнозов всего: {dataset['prediction_count']}; проверено: {dataset['prediction_replay']['examined']}.",
            f"  Пропущенных минут потока суммарно по активам: {gaps}; подтверждённых WIN/LOSS: {dataset['verified']['n']}.",
            f"  Исключения: {json.dumps(dataset['prediction_replay']['excluded'],ensure_ascii=False)}.",
            f"  Лимиты риска: {risk}."]
    lines+=['','## Ограничения','']+['- '+line for line in report['limitations']]
    if report['skipped']:lines+=['','## Пропущенные источники','']+['- '+str(row) for row in report['skipped']]
    return '\n'.join(lines)+'\n'


def write_report(report,output_dir):
    target=Path(output_dir);target.mkdir(parents=True,exist_ok=True)
    for name,content in (('audit.json',json.dumps(report,ensure_ascii=False,indent=2)),('audit.md',render_report(report))):
        temporary=target/(name+'.tmp');temporary.write_text(content,encoding='utf-8');temporary.replace(target/name)
    return target/'audit.md'


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('paths',nargs='*',type=Path)
    parser.add_argument('--paths',dest='extra_paths',nargs='+',type=Path,default=[])
    parser.add_argument('--output-dir',required=True,type=Path)
    parser.add_argument('--max-predictions',type=int,default=20000)
    args=parser.parse_args(argv)
    paths=args.paths+args.extra_paths
    if not paths:parser.error('Supply source databases, directories or backup ZIP files')
    report=audit_paths(paths,max_predictions_per_dataset=args.max_predictions)
    print(write_report(report,args.output_dir))
    print(json.dumps(dict(datasets=len(report['datasets']),unique_predictions=report['unique_prediction_count'],verified=report['verified_unique']['n'],duplicates=report['prediction_duplicate_rows'],truncated=report['truncated']),ensure_ascii=False))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
