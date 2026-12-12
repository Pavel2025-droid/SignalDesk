"""Local DEMO order-ledger snapshots, without quotes, trading or parameter search."""
from __future__ import annotations

import argparse
from collections import Counter,defaultdict
import csv
from datetime import datetime,timezone,timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile
import time
import uuid

from .audit_metrics import order_diagnostics,return_summary
from .model_validation import wilson_lower


FIELDS=('request_id','broker_id','asset','direction','amount','created','horizon','status','entry','exit',
        'profit','closed','payout','prediction_id','delivery_batch','message_id','source_kind','rule_version',
        'runtime_run_id','staking_mode','staking_profile')
NUMBERS={'amount','created','horizon','entry','exit','profit','closed','payout'}
MOSCOW=timezone(timedelta(hours=3))


def finite(value):return type(value) in (int,float) and math.isfinite(value)


def safe(value):
    if isinstance(value,float) and not math.isfinite(value):return {'nonfinite':repr(value)}
    if isinstance(value,dict):return {key:safe(item) for key,item in value.items()}
    if isinstance(value,(list,tuple)):return [safe(item) for item in value]
    return value


def packed(value):return json.dumps(safe(value),ensure_ascii=False,sort_keys=True,allow_nan=False)


def digest(value):return hashlib.sha256(packed(value).encode('utf-8')).hexdigest()


def _stamp(value,tz=timezone.utc):
    if not finite(value):return None
    try:return datetime.fromtimestamp(value,tz).isoformat()
    except (OverflowError,ValueError,OSError):return None


def _format(value,decimals=2,signed=False):
    return format(value,('+' if signed else '')+'.'+str(decimals)+'f') if finite(value) else 'н/д'


def default_data_folder():
    return Path(os.environ.get('LOCALAPPDATA',Path.home()/'AppData'/'Local'))/'SignalDesk2_3'


def discover_sources(data_dir=None,explicit_sources=None):
    paths=[]
    roots=list(explicit_sources) if explicit_sources is not None else [Path(data_dir or default_data_folder())]
    for raw in roots:
        root=Path(raw).expanduser().resolve()
        if root.is_dir():
            paths.extend(root.rglob('analysis.sqlite3'))
            if (root/'signaldesk.sqlite3').exists():paths.append(root/'signaldesk.sqlite3')
        else:paths.append(root)
    return sorted(set(path.resolve() for path in paths),key=lambda path:str(path).casefold())


def _read_source(path,source_id,as_of):
    info=dict(source_id=source_id,path=str(path),status='unread',rows_total=0,rows_included=0,
              future_rows_excluded=0,missing_created=0,missing_status=0,errors=[])
    occurrences=[];db=None
    try:
        stat=path.stat();info.update(bytes=stat.st_size,mtime_ns=stat.st_mtime_ns)
        db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        columns={row[1] for row in db.execute('PRAGMA table_info(demo_orders)')}
        if not {'asset','amount','created','status'}<=columns:
            info.update(status='unsupported_schema',errors=['DEMO_ORDERS_SCHEMA_UNAVAILABLE'])
            return info,occurrences
        fields=[name for name in FIELDS if name in columns]
        staking_columns={row[1] for row in db.execute('PRAGMA table_info(staking_orders)')}
        joined='request_id' in columns and 'request_id' in staking_columns
        join=' LEFT JOIN staking_orders s ON s.request_id=o.request_id' if joined else ''
        query='SELECT '+','.join('o.'+name for name in fields)
        if joined:
            query+=',s.request_id'+(',s.run_id' if 'run_id' in staking_columns else ',NULL')
            query+=',s.step' if 'step' in staking_columns else ',NULL'
        query+=' FROM demo_orders o'+join
        info['staking_join_available']=joined
        if joined:
            info['staking_rows_total']=db.execute('SELECT COUNT(*) FROM staking_orders').fetchone()[0]
            info['staking_orphan_rows']=db.execute('''SELECT COUNT(*) FROM staking_orders s
                WHERE NOT EXISTS(SELECT 1 FROM demo_orders o WHERE o.request_id=s.request_id)''').fetchone()[0]
        for values in db.execute(query):
            info['rows_total']+=1
            raw=dict(zip(fields,values[:len(fields)]));created=raw.get('created')
            if finite(created) and created>as_of:
                info['future_rows_excluded']+=1;continue
            row={name:raw.get(name) for name in FIELDS}
            flags=[]
            for name in NUMBERS:
                row[name]=raw.get(name) if finite(raw.get(name)) else None
            if not finite(created):info['missing_created']+=1;flags.append('created_timestamp_missing_or_invalid')
            status=raw.get('status')
            if not isinstance(status,str) or not status.strip():
                status='MISSING_STATUS';info['missing_status']+=1;flags.append('status_missing')
            else:status=status.upper().strip()
            row['stored_status']=safe(raw.get('status'));row['status']=status
            if status=='CLOSED' and row['closed'] is not None and row['closed']>as_of:
                row['status']='CLOSED_AFTER_ASOF';row['profit']=None;flags.append('closing_after_snapshot_cutoff')
            if status=='CLOSED' and row['closed'] is None:flags.append('closed_timestamp_missing')
            if row['amount'] is None or row['amount']<=0:flags.append('positive_stake_missing_for_R')
            if status=='CLOSED' and row['profit'] is None:flags.append('closed_profit_missing_or_invalid')
            binding=values[len(fields):] if joined else ()
            profile=('PROGRESSIVE_REGISTERED' if binding and binding[0] is not None else 'UNKNOWN')
            saved_mode=raw.get('staking_mode');saved_profile=raw.get('staking_profile')
            if isinstance(saved_mode,str) and saved_mode.strip():profile='SAVED_MODE:'+saved_mode
            if isinstance(saved_profile,str) and saved_profile.strip():profile='SAVED_PROFILE:'+saved_profile
            row.update(profile=profile,profile_evidence='saved_order_field' if profile.startswith('SAVED_') else
                       'staking_orders_join' if profile=='PROGRESSIVE_REGISTERED' else 'unavailable',
                       staking_run_id=binding[1] if binding else None,staking_step=binding[2] if binding else None)
            broker=raw.get('broker_id')
            broker=str(broker) if type(broker) in (str,int) and str(broker).strip() else None
            row['broker_id']=broker
            fallback=['fallback']+[float(raw[key]) if finite(raw.get(key)) else safe(raw.get(key))
                for key in ('request_id','asset','created','amount','direction')]
            item=dict(source_id=source_id,source=str(path),raw=safe(raw),order=row,
                fallback_key=digest(fallback),broker_key=digest(['broker',broker]) if broker else None,
                quality_flags=flags)
            occurrences.append(item);info['rows_included']+=1
        info['status']='read_only_ok'
        info['selected_orders_sha256']=digest(occurrences)
        info['orders_without_staking_registration']=sum(item['order']['profile']=='UNKNOWN' for item in occurrences)
    except (OSError,sqlite3.Error,ValueError,TypeError) as error:
        info.update(status='source_error',errors=[type(error).__name__]);occurrences=[]
    finally:
        if db is not None:db.rollback();db.close()
    return info,occurrences


def deduplicate_orders(occurrences):
    broker_by_fallback=defaultdict(set)
    for item in occurrences:
        if item['broker_key']:broker_by_fallback[item['fallback_key']].add(item['broker_key'])
    groups=defaultdict(list)
    for item in occurrences:
        matches=broker_by_fallback[item['fallback_key']]
        key=item['broker_key'] or (next(iter(matches)) if len(matches)==1 else item['fallback_key'])
        item['order_key']=key;groups[key].append(item)
    result=[]
    priority={'CLOSED':100,'CLOSED_AFTER_ASOF':80,'REJECTED':60,'OPEN':50,'UNKNOWN':40,'INTENT':30}
    for key,copies in groups.items():
        candidates=sorted(copies,key=lambda item:(-priority.get(item['order']['status'],0),
            -sum(item['order'].get(name) is not None for name in ('profit','broker_id','closed','entry','exit','amount','created')),item['source']))
        chosen=dict(candidates[0]['order']);conflicts=[]
        for name in ('asset','amount','direction'):
            values={packed(float(item['raw'][name]) if name=='amount' and finite(item['raw'].get(name))
                           else item['raw'].get(name)) for item in copies if item['raw'].get(name) is not None}
            if len(values)>1:conflicts.append(name+'_copy_conflict')
        closed_profits={item['order']['profit'] for item in copies
            if item['order']['status']=='CLOSED' and item['order']['profit'] is not None}
        if len(closed_profits)>1:conflicts.append('closed_profit_copy_conflict')
        if any(item['order']['status']=='CLOSED_CONFLICT' for item in copies):conflicts.append('recorded_closed_conflict')
        flags=sorted({flag for item in copies for flag in item['quality_flags']})
        profiles={item['order']['profile'] for item in copies if item['order']['profile']!='UNKNOWN'}
        if len(profiles)==1:
            profile=next(item['order'] for item in copies if item['order']['profile'] in profiles)
            for field in ('profile','profile_evidence','staking_run_id','staking_step'):chosen[field]=profile[field]
        elif len(profiles)>1:chosen.update(profile='PROFILE_CONFLICT',profile_evidence='conflicting_saved_evidence')
        if conflicts:chosen.update(status='CLOSED_CONFLICT',profit=None)
        amount,profit,payout=chosen['amount'],chosen['profit'],chosen['payout']
        if chosen['status']=='CLOSED' and finite(profit) and finite(amount) and amount>0:
            if profit>0 and finite(payout) and 0<=payout<=100 and abs(profit-amount*payout/100)>.010000001:
                flags.append('recorded_win_profit_disagrees_with_recorded_payout')
            if profit<0 and abs(profit+amount)>.010000001:flags.append('recorded_loss_differs_from_full_stake')
            if finite(chosen['entry']) and finite(chosen['exit']) and chosen['direction'] in ('call','put'):
                delta=chosen['exit']-chosen['entry']
                expected=0 if delta==0 else 1 if (delta>0)==(chosen['direction']=='call') else -1
                observed=1 if profit>0 else -1 if profit<0 else 0
                if expected!=observed:flags.append('recorded_prices_and_profit_sign_disagree')
        chosen.update(order_key=key,occurrence_count=len(copies),duplicate_count=len(copies)-1,
            source_count=len({item['source'] for item in copies}),sources=sorted({item['source'] for item in copies}),
            status_variants=sorted({item['order']['status'] for item in copies}),
            conflict_reasons=conflicts,ledger_quality_flags=sorted(set(flags)))
        result.append(chosen)
    return sorted(result,key=lambda row:(row['created'] if row['created'] is not None else float('inf'),row['order_key']))


def financial_assessment(orders):
    """Describe sizing and unresolved ledger risk without inferring an edge.

    Unit returns use recorded profit / recorded stake, not an assumed payout.
    The full-stake loss case is a stress scenario, never a settlement label.
    """
    closed=[row for row in orders if row['status']=='CLOSED' and finite(row.get('profit'))]
    usable=[row for row in closed if finite(row.get('amount')) and row['amount']>0
            and finite(row['profit']/row['amount'])]
    returns=[row['profit']/row['amount'] for row in usable]
    turnover=math.fsum(row['amount'] for row in usable)
    matched_cash=math.fsum(row['profit'] for row in usable)
    uncertain=[row for row in orders if row['status']!='REJECTED'
               and not (row['status']=='CLOSED' and finite(row.get('profit')))]
    unknown=[row for row in uncertain if not finite(row.get('amount')) or row['amount']<=0
             or 'amount_copy_conflict' in row.get('conflict_reasons',[])]
    known=[row for row in uncertain if row not in unknown]
    exposure=math.fsum(row['amount'] for row in known)
    net=math.fsum(row['profit'] for row in closed)
    mean=math.fsum(returns)/len(returns) if returns else None
    rules=sorted({str(row.get('rule_version') or 'UNRECORDED') for row in orders})
    runtimes=sorted({str(row.get('runtime_run_id') or 'UNRECORDED') for row in orders})
    flags=[]
    if uncertain:flags.append('UNRESOLVED_LEDGER_EXPOSURE')
    if unknown:flags.append('UNBOUNDED_BY_AVAILABLE_STAKE_METADATA')
    if len(usable)!=len(closed):flags.append('INCOMPLETE_UNIT_RETURN_COVERAGE')
    if matched_cash>0 and mean is not None and mean<0:flags.append('POSITIVE_CASH_NEGATIVE_UNIT_RETURN')
    if 'UNRECORDED' in rules:flags.append('MODEL_VERSION_NOT_RECORDED')
    if 'UNRECORDED' in runtimes:flags.append('RUNTIME_NOT_RECORDED')
    if len(rules)>1:flags.append('MIXED_MODEL_PROVENANCE')
    if len(runtimes)>1:flags.append('MIXED_RUNTIME_PROVENANCE')
    return dict(scope='descriptive_recorded_DEMO_ledger_not_strategy_validation',
        account_currency=None,currency_state='not_inferred_from_ledger',
        unit_returns=dict(n=len(returns),closed_finite_profit=len(closed),
            excluded=len(closed)-len(returns),sum_per_one_unit_stake=math.fsum(returns),
            mean_per_one_unit_stake=mean,payout_assumed=False,
            interpretation='recorded_profit_divided_by_each_own_stake; not_account_ROI_or_OOS_edge'),
        turnover=dict(closed_usable_stakes=turnover,matched_recorded_profit=matched_cash,
            return_on_closed_staked_amount=matched_cash/turnover if turnover else None,
            interpretation='stake_weighted_recorded_return; excludes_unresolved_orders; not_account_ROI'),
        unresolved=dict(orders=len(uncertain),status_counts=dict(sorted(Counter(row['status'] for row in uncertain).items())),
            known_stake_orders=len(known),known_stake_virtual=exposure,unknown_stake_orders=len(unknown),
            full_stake_loss_scenario_virtual=exposure if not unknown else None,
            closed_cash_after_full_stake_loss_scenario=net-exposure if not unknown else None,
            scope='recorded_uncertain_orders_only; scenario_not_realized_loss_or_account_exposure'),
        provenance=dict(rule_versions=rules,runtime_ids=runtimes),reason_codes=flags,
        validated_strategy_edge=None,real_money_readiness='NOT_ESTABLISHED_BY_LEDGER_REPORT')


def _summary(orders):
    cash=[row for row in orders if row['status']=='CLOSED' and finite(row['profit'])]
    cash.sort(key=lambda row:(row.get('closed') if finite(row.get('closed')) else row.get('created') or 0,
                              str(row.get('broker_id') or row.get('request_id'))))
    profits=[row['profit'] for row in cash];wins=sum(v>0 for v in profits);losses=sum(v<0 for v in profits)
    decisive=wins+losses;n=len(cash)
    lower=wilson_lower(wins,decisive) if decisive else None
    upper=1-wilson_lower(losses,decisive) if decisive else None
    money=return_summary(profits)
    timed_orders=[row for row in orders if row['status']!='CLOSED' or finite(row.get('closed')) or finite(row.get('created'))]
    created=[row['created'] for row in orders if finite(row.get('created'))]
    closed=[row['closed'] for row in orders if row['status']=='CLOSED' and finite(row.get('closed'))]
    times=dict(first_created=min(created,default=None),latest_created=max(created,default=None),
               first_closed=min(closed,default=None),latest_closed=max(closed,default=None))
    date_range={key+'_ts':value for key,value in times.items()}
    date_range.update({key+'_at_'+label:_stamp(value,tz) for key,value in times.items()
                       for label,tz in (('utc',timezone.utc),('msk',MOSCOW))})
    return dict(unique_orders=len(orders),status_counts=dict(sorted(Counter(row['status'] for row in orders).items())),
        closed_recorded=sum(row['status']=='CLOSED' for row in orders),closed_finite_profit=n,wins=wins,losses=losses,
        closed_missing_profit=sum(row['status']=='CLOSED' and not finite(row['profit']) for row in orders),
        date_range=date_range,latest_created_at_utc=date_range['latest_created_at_utc'],
        latest_created_at_msk=date_range['latest_created_at_msk'],
        latest_closed_at_utc=date_range['latest_closed_at_utc'],latest_closed_at_msk=date_range['latest_closed_at_msk'],
        ties=sum(v==0 for v in profits),directional_n=decisive,win_rate=wins/decisive if decisive else None,
        wilson95_descriptive=dict(lower=lower,upper=upper,n=decisive,
            interpretation='Descriptive interval for this ledger sample, not the next-trade probability.'),
        cash=dict(net_virtual=math.fsum(profits),gross_profit_virtual=money['gross_profit_r'],
            gross_loss_virtual=money['gross_loss_r'],profit_factor=money['profit_factor'],
            average_win_virtual=money['average_win_r'],average_loss_virtual=money['average_loss_r'],
            max_drawdown_virtual=money['max_drawdown_additive_r'],scope='finite_CLOSED_profit_only_not_account_balance'),
        missing_stake_for_R=sum(not finite(row['amount']) or row['amount']<=0 for row in cash),
        chronology_missing_orders=len(orders)-len(timed_orders),stake_normalized=order_diagnostics(timed_orders),
        financial_assessment=financial_assessment(orders),
        ledger_quality_flag_counts=dict(sorted(Counter(flag for row in orders for flag in row['ledger_quality_flags']).items())))


def build_trade_report(paths,as_of=None):
    as_of=time.time() if as_of is None else as_of
    if not finite(as_of) or as_of<0:raise ValueError('A finite snapshot cutoff is required')
    occurrences=[];sources=[]
    for source_id,path in enumerate(discover_sources(explicit_sources=paths),1):
        info,items=_read_source(path,source_id,as_of);sources.append(info);occurrences.extend(items)
    orders=deduplicate_orders(occurrences)
    groups={}
    for field in ('asset','direction','profile','rule_version','runtime_run_id','payout'):
        parts=defaultdict(list)
        for row in orders:parts[str(row.get(field) or 'UNKNOWN')].append(row)
        groups['by_'+field]={key:_summary(rows) for key,rows in sorted(parts.items())}
    return dict(schema_version=2,snapshot_id=uuid.uuid4().hex,as_of_ts=as_of,
        as_of_utc=datetime.fromtimestamp(as_of,timezone.utc).isoformat(),mode='READ_ONLY_LOCAL_DEMO_ORDER_STATISTICS',
        summary=_summary(orders),**groups,sources=sources,orders=orders,occurrences=occurrences,
        accounting=dict(source_rows=sum(info['rows_total'] for info in sources),included_occurrences=len(occurrences),
            duplicate_occurrences=len(occurrences)-len(orders),unique_orders=len(orders),
            future_rows_excluded=sum(info['future_rows_excluded'] for info in sources),
            missing_status_occurrences=sum(info['missing_status'] for info in sources),
            conflict_keys=sum(bool(row['conflict_reasons']) for row in orders),
            source_errors=sum(info['status']=='source_error' for info in sources),
            unsupported_sources=sum(info['status']=='unsupported_schema' for info in sources)),
        policy=dict(parameter_changes=False,winner_only_selection=False,all_statuses_included=True,
            cash_from_recorded_profit=True,payout_used_to_rewrite_profit=False,quotes_read=False),
        limitations=[
            'Only local DEMO ledgers are combined. No account identifier exists to verify cross-account broker-ID uniqueness.',
            'CLOSED profit is recorded ledger evidence, not an independently reconciled broker statement or account balance.',
            'Status is the latest stored state, not an event-sourced history. Future-created rows and known future closes are excluded from cutoff cash.',
            'Undated CLOSED rows retain recorded profit; drawdown sorts them by creation as a documented fallback, not a proven settlement time.',
            'Historical staking base is not inferred from amount or current staking_state. Unregistered orders may be fixed mode or missing registration.',
            'Descriptive groups and intervals are not trading probabilities, selected winners, or evidence for parameter tuning.',
            'No account currency or equity is inferred. Turnover return is not account ROI; unresolved full-stake losses are scenarios only.',
        ])


def render_trade_report(report):
    s=report['summary'];cash=s['cash'];a=report['accounting']
    percent=f"{100*s['win_rate']:.2f}%" if s['win_rate'] is not None else 'н/д'
    period=s.get('date_range',{})
    latest_close=s.get('latest_closed_at_msk') or 'н/д'
    normalized=s['stake_normalized']['returns']
    finance=s['financial_assessment'];unit=finance['unit_returns'];risk=finance['unresolved']
    lines=['# Аналитика сохранённых DEMO-сделок','',f"Срез UTC: {report['as_of_utc']}.",
        f"Период создания сохранённых заявок МСК: {period.get('first_created_at_msk') or 'н/д'} — {period.get('latest_created_at_msk') or 'н/д'}.",
        f"Последнее сохранённое закрытие МСК: {latest_close}; UTC: {s.get('latest_closed_at_utc') or 'н/д'}.",
        'Далее приведён результат за сохранённую историю сделок, а не прибыль за день формирования отчёта.',
        f"Уникальных заявок: {s['unique_orders']}; CLOSED с численным profit: {s['closed_finite_profit']}.",
        f"WIN {s['wins']} · LOSS {s['losses']} · TIE {s['ties']}; WIN/(WIN+LOSS): {percent}.",
        f"Записанный результат CLOSED: {cash['net_virtual']:+.2f} виртуальных единиц; это не баланс счёта.",
        f"Максимальная просадка суммы закрытий: {cash['max_drawdown_virtual']:.2f}.",
        f"PF по записанному profit: {_format(cash['profit_factor'],4)}; средний WIN: {_format(cash['average_win_virtual'],2,True)}; средний LOSS: {_format(cash['average_loss_virtual'],2,True)} виртуальных единиц.",
        f"Нормировка на ставку (1 R = размер ставки): среднее {_format(normalized['mean_r'],4,True)} R на закрытие; PF единичной ставки: {_format(normalized['profit_factor'],4)}.",
        f"Единичная ставка по записанным profit/amount: {unit['n']} из {unit['closed_finite_profit']} закрытий; среднее {_format(unit['mean_per_one_unit_stake'],4,True)}. Выплата 92% не подставлялась.",
        f"Неопределённые заявки: {risk['orders']}; известная сумма ставок {_format(risk['known_stake_virtual'])}; неизвестная сумма у {risk['unknown_stake_orders']} заявок.",
        f"Сценарий потери полных ставок неопределённых заявок: {_format(risk['full_stake_loss_scenario_virtual'])}; CLOSED плюс этот сценарий: {_format(risk['closed_cash_after_full_stake_loss_scenario'],2,True)} виртуальных единиц. Это не записанный убыток.",
        f"Финансовые ограничения вывода: {packed(finance['reason_codes'])}. Валюта счёта не предполагается; доходность счёта и преимущество стратегии этим отчётом не установлены.",
        f"Статусы: {packed(s['status_counts'])}.",f"Дубли источников: {a['duplicate_occurrences']}; конфликтных ключей: {a['conflict_keys']}.",
        f"Ошибок источников: {a['source_errors']}; без схемы demo_orders: {a['unsupported_sources']}.",
        f"Флаги качества журнала: {packed(s['ledger_quality_flag_counts'])}.",'',
        '## Разбивка всей выборки','', '| Группа | Заявки | WIN | LOSS | TIE | Profit CLOSED | Среднее R |', '|---|---:|---:|---:|---:|---:|---:|']
    interval=s['wilson95_descriptive']
    if interval['lower'] is not None:
        lines.insert(9,f"Описательный 95%-интервал доли WIN: {100*interval['lower']:.2f}–{100*interval['upper']:.2f}% по {interval['n']} WIN/LOSS; это не вероятность следующей сделки.")
    for field in ('by_asset','by_direction','by_profile','by_rule_version','by_runtime_run_id','by_payout'):
        for name,item in report[field].items():
            label=str(name).replace('|','\\|').replace('\n',' ')
            mean_r=item['stake_normalized']['returns']['mean_r']
            lines.append(f"| {field}: {label} | {item['unique_orders']} | {item['wins']} | {item['losses']} | {item['ties']} | {item['cash']['net_virtual']:+.2f} | {_format(mean_r,4,True)} |")
    lines+=['','## Ограничения','']+['- '+text for text in report['limitations']]
    lines+=['','Стратегия и параметры торговли не изменялись. UNKNOWN/OPEN/INTENT/REJECTED не подменяются проигрышами или нулевой прибылью.']
    return '\n'.join(lines)+'\n'


def write_trade_report(report,output_dir):
    folder=Path(output_dir).resolve();folder.mkdir(parents=True,exist_ok=True)
    snapshot=folder/'snapshots'/report['snapshot_id'];snapshot.mkdir(parents=True,exist_ok=False)
    report=dict(report,artifacts=dict(origin_occurrences=f"snapshots/{report['snapshot_id']}/origin_occurrences.json",
        immutable_report=f"snapshots/{report['snapshot_id']}/snapshot_report.json",
        orders='orders.json',statistics_json='trade_statistics.json',statistics_markdown='trade_statistics.md',
        statistics_csv='trade_statistics.csv',statistics_sqlite='trade_statistics.sqlite3'))
    with (snapshot/'origin_occurrences.json').open('x',encoding='utf-8') as stream:stream.write(packed(report['occurrences'])+'\n')
    with (snapshot/'snapshot_report.json').open('x',encoding='utf-8') as stream:stream.write(packed(report)+'\n')
    staging=tempfile.TemporaryDirectory(prefix='.trade_statistics_',dir=folder)
    stage=Path(staging.name)
    files={suffix:stage/('trade_statistics.'+suffix) for suffix in ('json','md','csv','sqlite3')}
    with (stage/'orders.json').open('x',encoding='utf-8') as stream:stream.write(packed(report['orders'])+'\n')
    files['json'].write_text(json.dumps(safe(report),ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
    files['md'].write_text(render_trade_report(report),encoding='utf-8')
    csv_fields=('order_key','broker_id','request_id','asset','direction','amount','created','status','profit','closed','payout','profile','occurrence_count')
    with files['csv'].open('x',encoding='utf-8-sig',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=csv_fields);writer.writeheader()
        for row in report['orders']:
            values={name:row.get(name) for name in csv_fields}
            for name,value in values.items():
                if isinstance(value,str) and value.startswith(('=','+','-','@')):values[name]="'"+value
            writer.writerow(values)
    db=sqlite3.connect(files['sqlite3'])
    try:
        db.executescript('''CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);
            CREATE TABLE sources(source_id INTEGER PRIMARY KEY,path TEXT,details_json TEXT);
            CREATE TABLE orders(order_key TEXT PRIMARY KEY,asset TEXT,direction TEXT,amount REAL,created REAL,
                status TEXT,profit REAL,closed REAL,payout REAL,profile TEXT,details_json TEXT);
            CREATE TABLE occurrences(id INTEGER PRIMARY KEY,order_key TEXT,source_id INTEGER,details_json TEXT);''')
        db.execute('INSERT INTO metadata VALUES (?,?)',('report',packed({key:value for key,value in report.items() if key not in ('orders','occurrences')})))
        db.executemany('INSERT INTO sources VALUES (?,?,?)',[(row['source_id'],row['path'],packed(row)) for row in report['sources']])
        db.executemany('INSERT INTO orders VALUES (?,?,?,?,?,?,?,?,?,?,?)',[(row['order_key'],row['asset'],row['direction'],row['amount'],row['created'],row['status'],row['profit'],row['closed'],row['payout'],row['profile'],packed(row)) for row in report['orders']])
        db.executemany('INSERT INTO occurrences(order_key,source_id,details_json) VALUES (?,?,?)',[(row['order_key'],row['source_id'],packed(row)) for row in report['occurrences']])
        db.commit()
    finally:db.close()
    published={}
    for source in [stage/'orders.json',files['sqlite3'],files['csv'],files['md'],files['json']]:
        target=folder/source.name;temp=folder/(source.name+'.'+report['snapshot_id']+'.tmp')
        shutil.copyfile(source,temp);temp.replace(target);published[source.name]=str(target)
    published['immutable_occurrences']=str(snapshot/'origin_occurrences.json')
    published['immutable_report']=str(snapshot/'snapshot_report.json')
    published['snapshot_folder']=str(snapshot)
    staging.cleanup()
    return published


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir',type=Path,default=default_data_folder())
    parser.add_argument('--sources',type=Path,nargs='+')
    parser.add_argument('--output-dir',type=Path,required=True)
    parser.add_argument('--as-of',type=float,default=None,help='Unix UTC cutoff; latest stored states are not historical events')
    args=parser.parse_args(argv)
    paths=discover_sources(args.data_dir,args.sources)
    report=build_trade_report(paths,args.as_of);files=write_trade_report(report,args.output_dir)
    print(packed(dict(summary=report['summary'],accounting=report['accounting'],files=files)))
    return 0


if __name__=='__main__':raise SystemExit(main())
