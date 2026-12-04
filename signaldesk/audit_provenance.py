"""Read-only source-artifact provenance and uncertainty for an existing audit.

Only an existing audit, derived forecast records and source release files are
read. Quote ledgers, credentials, running processes and trading are untouched.
Current source hashes never establish the code loaded by a historical process.
"""
from __future__ import annotations

import argparse
import ast
from collections import Counter,defaultdict
from datetime import datetime,timedelta,timezone
import hashlib
import json
import math
from pathlib import Path
import random
import re
import sqlite3
import statistics
import zipfile

from .signal_selection import is_currency_pair


CRITICAL_FILES = (
    'signaldesk/project_audit.py','signaldesk/model_validation.py','signaldesk/night.py',
    'signaldesk/decision_quality.py','signaldesk/signal_receipts.py','signaldesk/telegram_notify.py',
    'signaldesk/signal_selection.py','signaldesk/adaptive_spikes.py','signaldesk/subscription_schedule.py',
    'signaldesk/label_coverage.py',
    'signaldesk/random_time_baseline.py','signaldesk/audit_metrics.py','signaldesk/audit_provenance.py',
)
MOSCOW = timezone(timedelta(hours=3))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def wilson(wins,n,*,quantile=.975):
    if type(wins) is not int or type(n) is not int or n<0 or not 0<=wins<=n:
        raise ValueError('Integer counts satisfying 0 <= wins <= n are required')
    if not .5<quantile<1:
        raise ValueError('A normal quantile between .5 and 1 is required')
    if n==0:return dict(n=0,wins=0,point=None,lower=None,upper=None)
    p=wins/n;z=statistics.NormalDist().inv_cdf(quantile);den=1+z*z/n
    center=(p+z*z/(2*n))/den
    radius=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/den
    return dict(n=n,wins=wins,point=p,lower=center-radius,upper=center+radius,z=z,
                assumption='independent_identically_distributed_bernoulli')


def _percentile(values,level):
    position=(len(values)-1)*level;left=int(position);right=min(left+1,len(values)-1)
    return values[left]+(values[right]-values[left])*(position-left)


def cluster_uncertainty(counts,*,replicates=5000,seed=20261128):
    """Resample whole (n,wins) clusters; independence between clusters is assumed."""
    rows=list(counts)
    if any(type(n) is not int or type(w) is not int or n<=0 or not 0<=w<=n for n,w in rows):
        raise ValueError('Clusters need positive integer counts and valid wins')
    if type(replicates) is not int or replicates<100:
        raise ValueError('At least 100 bootstrap replicates are required')
    clusters=len(rows);n=sum(row[0] for row in rows);wins=sum(row[1] for row in rows)
    result=dict(clusters=clusters,n=n,wins=wins,point=wins/n if n else None,
                method='paired_cluster_bootstrap_percentile_95',replicates=replicates,seed=seed,
                assumption='clusters_independent; dependence_inside_cluster_preserved',
                lower=None,upper=None,status='too_few_clusters' if clusters<10 else 'approximate')
    if clusters<10:return result
    rng=random.Random(seed);draws=[]
    for _ in range(replicates):
        chosen=rng.choices(rows,k=clusters)
        draws.append(sum(row[1] for row in chosen)/sum(row[0] for row in chosen))
    draws.sort()
    result.update(lower=_percentile(draws,.025),upper=_percentile(draws,.975))
    return result


def method_hashes(data):
    """AST fingerprints compare available functions, not historical execution."""
    result={}
    try:tree=ast.parse(data.decode('utf-8-sig'))
    except (ValueError,SyntaxError,UnicodeError):return result
    for node in ast.walk(tree):
        if isinstance(node,ast.ClassDef):
            for method in node.body:
                if isinstance(method,(ast.FunctionDef,ast.AsyncFunctionDef)) and method.name in ('signal','predict','evaluate'):
                    result[node.name+'.'+method.name]=digest(ast.dump(method,include_attributes=False).encode())
    return result


def inspect_release(path,working_hashes):
    """Hash only selected source files; never extract or read archived user DBs."""
    path=Path(path)
    result=dict(name=path.name,bytes=path.stat().st_size,critical={},build_info=[],
                historical_execution_proven=False)
    if path.stat().st_size<=2_000_000:result['archive_sha256']=digest(path.read_bytes())
    else:result['archive_sha256']=None  # Avoid a large backup read during another audit.
    with zipfile.ZipFile(path) as archive:
        names=archive.namelist();manifest_maps={}
        for name in names:
            if name.endswith('MANIFEST.sha256'):
                info=archive.getinfo(name)
                if info.file_size>500000:continue
                entries={}
                for line in archive.read(name).decode('utf-8-sig',errors='replace').splitlines():
                    if re.fullmatch(r'[0-9a-fA-F]{64}  .+',line):
                        checksum,relative=line.split('  ',1);entries[relative]=checksum.lower()
                manifest_maps[name[:-len('MANIFEST.sha256')]]=entries
            if name.endswith('BUILD_INFO.json') and archive.getinfo(name).file_size<=64000:
                try:info=json.loads(archive.read(name))
                except (ValueError,UnicodeError):continue
                result['build_info'].append(dict(member=name,version=info.get('version'),built_at_utc=info.get('built_at_utc')))
        for target in CRITICAL_FILES:
            variants=[]
            for name in names:
                if name!=target and not name.endswith('/'+target):continue
                if archive.getinfo(name).file_size>2_000_000:continue
                data=archive.read(name);checksum=digest(data)
                prefix=name[:-len(target)];claimed=manifest_maps.get(prefix,{}).get(target)
                variant=dict(member=name,sha256=checksum,manifest_claim=claimed,
                             manifest_matches=checksum==claimed if claimed else None)
                if target.endswith('/night.py'):variant['method_ast_hashes']=method_hashes(data)
                variants.append(variant)
            if variants:
                checksums={item['sha256'] for item in variants}
                result['critical'][target]=dict(variants=variants,
                    all_variants_match_working=checksums=={working_hashes.get(target)},
                    multiple_versions=len(checksums)>1)
    return result


def record_cohort(path,expected,expected_as_of=None,expected_window_seconds=None):
    """Read the finished derived audit, never the live quote databases."""
    db=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=2)
    try:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        metadata={key:json.loads(value) for key,value in db.execute('SELECT key,value FROM metadata')}
        versions=Counter();markets=Counter();minutes=defaultdict(lambda:[0,0]);blocks=defaultdict(lambda:[0,0]);hours=defaultdict(lambda:[0,0]);days=defaultdict(lambda:[0,0])
        n=wins=invalid=0;first=last=None
        cutoff=datetime.fromisoformat(str(expected_as_of).replace('Z','+00:00')).timestamp() if expected_as_of else None
        first_allowed=cutoff-expected_window_seconds if cutoff is not None and expected_window_seconds is not None else None
        for asset,model,version,created,outcome in db.execute('''SELECT asset,model,model_version,created,verified_outcome
            FROM forecasts WHERE independent_verified=1'''):
            if (type(created) not in (int,float) or not math.isfinite(created) or outcome not in ('WIN','LOSS')
                    or (cutoff is not None and created>cutoff) or (first_allowed is not None and created<first_allowed)):
                invalid+=1;continue
            won=outcome=='WIN';n+=1;wins+=won;first=min(first,created) if first is not None else created;last=max(last,created) if last is not None else created
            versions[(model,version)]+=1
            markets['currency_otc' if is_currency_pair(asset) and asset.lower().endswith('_otc')
                    else 'currency_regular' if is_currency_pair(asset) else 'other_assets']+=1
            for group,key in ((minutes,int(created//60)),(blocks,int(created//900)),(hours,int(created//3600)),
                              (days,datetime.fromtimestamp(created,MOSCOW).date().isoformat())):
                group[key][0]+=1;group[key][1]+=won
        same_totals=(n==expected['n'] and wins==expected['wins'] and invalid==0)
        actual_as_of=metadata.get('original_at_utc')
        try:
            same_as_of=(expected_as_of is None or datetime.fromisoformat(str(actual_as_of).replace('Z','+00:00'))
                        ==datetime.fromisoformat(str(expected_as_of).replace('Z','+00:00')))
        except ValueError:same_as_of=False
        result=dict(path=str(Path(path).resolve()),metadata=metadata,n=n,wins=wins,invalid_rows=invalid,
                    matches_original_verified_totals=same_totals,matches_original_as_of=same_as_of,
                    exact_original_keyset_hash_recorded=False,first_created=first,last_created=last,
                    interpretation='frozen_original_legacy_replay_not_corrected_live_validation',
                    known_legacy_settlement_clock_violations=metadata.get('strict_verified_settlement_received_before_quote_timestamp_count'),
                    models=[dict(model=k[0],model_version=k[1],n=v) for k,v in sorted(versions.items(),key=lambda kv:str(kv[0]))],
                    markets=dict(markets),cluster_counts=dict(minutes=len(minutes),blocks_15min=len(blocks),hours=len(hours),days=len(days)))
        if same_totals and same_as_of:
            result['uncertainty']={label:cluster_uncertainty([tuple(value) for _,value in sorted(group.items())])
                                   for label,group in (('minute_clusters',minutes),('blocks_15min',blocks),('hour_clusters',hours),('day_clusters',days))}
        else:result['uncertainty']=dict(status='cohort_mismatch_no_interval_attribution')
        return result
    finally:db.rollback();db.close()


def build_provenance(audit_path,project_root,release_dir,records_path=None,run_sources_dir=None):
    audit_path,project_root,release_dir=map(Path,(audit_path,project_root,release_dir))
    raw=audit_path.read_bytes();audit=json.loads(raw.decode('utf-8-sig'));verified=audit['verified_unique']
    at=datetime.fromisoformat(audit['at_utc']);start=at-timedelta(seconds=audit['window_seconds'])
    working_bytes={name:(project_root/name).read_bytes() if (project_root/name).is_file() else None for name in CRITICAL_FILES}
    hashes={name:digest(data) if data is not None else None for name,data in working_bytes.items()}
    source_code={}
    for name in ('signaldesk/project_audit.py','signaldesk/model_validation.py','signaldesk/label_coverage.py',
                 'signaldesk/random_time_baseline.py','signaldesk/audit_metrics.py','signaldesk/audit_provenance.py'):
        if hashes.get(name):source_code[name]=hashes[name]
    summary=dict(two_sided_95_iid=wilson(verified['wins'],verified['n']),
                 one_sided_95_iid_upper=wilson(verified['wins'],verified['n'],quantile=.95))
    p=verified['wins']/verified['n'] if verified['n'] else None
    summary['payoff_comparison']=dict(equal_plus_minus_1R_break_even=.5,payout_92_break_even=1/1.92,
        expected_net_R_at_constant_92=p*1.92-1 if p is not None else None,
        expected_net_R_equal_plus_minus_1=p*2-1 if p is not None else None,
        historical_profit_computed=False,historical_payouts_available=verified.get('historical_payouts_available',False))
    datasets=[]
    for item in audit.get('datasets',[]):
        datasets.append({key:item.get(key) for key in ('source','quote_time_range','prediction_count','verified','prediction_replay')})
    report=dict(generated_at_utc=datetime.now(timezone.utc).isoformat(),mode='READ_ONLY_PROVENANCE_AUDIT',
        original_audit=dict(path=str(audit_path.resolve()),sha256=digest(raw),at_utc=audit['at_utc'],
            window_start_utc=start.isoformat(),window_end_utc=at.isoformat(),window_seconds=audit['window_seconds'],
            prediction_limit_per_dataset=audit.get('prediction_limit_per_dataset'),truncated=audit.get('truncated'),
            verified_unique=verified,by_day_msk=audit.get('by_day_msk'),asset_count=len(audit.get('by_asset',{})),
            includes_non_currency_assets=any(not is_currency_pair(asset) for asset in audit.get('by_asset',{})),
            datasets=datasets),statistics=summary,
        current_snapshot=dict(project_root=str(project_root.resolve()),critical_sha256=hashes,
            auditor_files_sha256_observed_now=source_code,
            night_method_ast_hashes=method_hashes(working_bytes.get('signaldesk/night.py') or b''),
            git_history_available=any((parent/'.git').exists() for parent in (project_root,*project_root.parents))),
        releases=[inspect_release(path,hashes) for path in sorted(release_dir.glob('*.zip'))],
        exact_historical_generator_build='NOT_IDENTIFIABLE_FROM_AVAILABLE_METADATA',
        original_auditor_execution_hash='NOT_RECORDED_IN_ORIGINAL_AUDIT',
        limitations=[
            'Исторические строки не сохраняют SHA-256 исходников/сборки, поэтому точный исполнявшийся код им не приписывается.',
            'Текущий файл исходников может отличаться от кода, уже загруженного работающим Python-процессом.',
            'Совпадение доступного архива с текущими файлами не доказывает запуск этого архива для старого прогноза или аудита.',
            'Одинаковая строка версии 2.6.0 в нескольких архивах не является уникальным идентификатором сборки.',
            'Интервалы Bernoulli/Wilson предполагают независимость наблюдений; валютные пары одной минуты могут быть зависимы.',
            'Кластерный bootstrap также приближённый: предполагается независимость кластеров; длительная зависимость между блоками может сохраняться.',
            'Три торговых дня недостаточны для надёжного вывода по независимым дням и не гарантируют будущий результат.',
            'Расчёт при постоянной выплате92% — сценарная арифметика, не восстановленная денежная прибыль исторических прогнозов.',
        ])
    report['original_audit']['worker_order_results']={key:audit.get(key) for key in (
        'unique_order_count','recorded_order_states','recorded_closed_order_profit')}
    frozen=Path(run_sources_dir) if run_sources_dir else Path(records_path).parent if records_path else None
    if frozen:
        report['reconstruction_run_source_copies']={}
        for name,target in (('run_source_model_validation.py','signaldesk/model_validation.py'),
                            ('run_source_label_coverage.py','signaldesk/label_coverage.py'),
                            ('run_source_random_time_baseline.py','signaldesk/random_time_baseline.py')):
            path=frozen/name
            if path.is_file():
                checksum=digest(path.read_bytes())
                report['reconstruction_run_source_copies'][name]=dict(path=str(path.resolve()),sha256=checksum,
                    matches_current_file=checksum==hashes.get(target),
                    role='frozen_source_for_new_reconstruction_not_proof_of_original_auditor_execution')
    if records_path and Path(records_path).is_file():report['derived_record_cohort']=record_cohort(records_path,verified,audit['at_utc'],audit['window_seconds'])
    else:report['derived_record_cohort']=dict(status='not_available_no_cluster_interval_from_aggregates')
    report['current_snapshot']['changed_during_scan']=[name for name,checksum in hashes.items()
        if ((digest((project_root/name).read_bytes()) if (project_root/name).is_file() else None)!=checksum)]
    if digest(audit_path.read_bytes())!=report['original_audit']['sha256']:
        raise ValueError('The input audit changed during the provenance scan')
    return report


def render_report(report):
    audit=report['original_audit'];stats=report['statistics'];iid=stats['two_sided_95_iid'];one=stats['one_sided_95_iid_upper']
    lines=['# Происхождение меток и неопределённость результата','',
        f"Исходный аудит: {audit['at_utc']}; окно {audit['window_start_utc']} — {audit['window_end_utc']}.",
        f"Проверено {iid['wins']}/{iid['n']} = {iid['point']:.8%}; активов {audit['asset_count']}"+
            (', включая невалютные инструменты.' if audit['includes_non_currency_assets'] else '.'),
        '', '## Какой сборке относится результат','',
        'Это общий ретроспективный результат архивных прогнозов за '+', '.join(sorted(audit.get('by_day_msk',{})))+
            ', а не результат новой continuous-сессии.',
        'Точную историческую сборку установить нельзя: старые строки не сохраняют хэш кода и уникальный идентификатор сборки.',
        'Семейство алгоритма — проверяемый SMA3/10 на 60 секунд. Конкретные версии строк перечислены ниже при наличии производного реестра.',
        'Хэши аудитора сняты с доступных файлов сейчас; исходный audit.json не записал хэш исполнявшегося аудитора.',
        '', '## Проверка заявления «верхняя граница 50,3%»','',
        f"При условии независимых Bernoulli-наблюдений двусторонний 95% Wilson: {iid['lower']:.5%} — {iid['upper']:.5%}.",
        f"Односторонний верхний 95% Wilson: {one['upper']:.5%}. Именно он округляется до 50,3%.",
        'Это разные интервалы. При зависимости прогнозов ни один из этих биномиальных расчётов не даёт гарантированной кластерной границы.',
        '', '## Кластерная неопределённость','']
    cohort=report.get('derived_record_cohort',{})
    if 'uncertainty' not in cohort:
        lines += ['Исходный audit.json содержит только агрегаты; минутные кластеры из них не восстанавливаются.','']
    elif not cohort.get('matches_original_verified_totals') or not cohort.get('matches_original_as_of'):
        lines += ['Производный реестр имеет другой состав выборки. Его интервал исходным 49,787% не приписывается.','']
    else:
        for label,title in (('minute_clusters','Кластеры по минуте'),('blocks_15min','Блоки по 15 минут'),('hour_clusters','Кластеры по часу'),('day_clusters','Кластеры по дню')):
            value=cohort['uncertainty'][label]
            interval=f"{value['lower']:.4%} — {value['upper']:.4%}" if value.get('lower') is not None else 'слишком мало независимых кластеров'
            lines.append(f"- {title}: {value['clusters']}, приближённый 95% интервал {interval}.")
        lines += ['', 'Пары одной минуты пересэмплируются вместе. Пятнадцатиминутные блоки сохраняют часть зависимости во времени; это не гарантия независимости разных блоков.','']
        lines += ['Производный реестр сверён с исходными итогами и временем среза. В исходном JSON не было хэша полного набора ключей; криптографически доказать идентичность этого набора задним числом нельзя.','']
        if cohort.get('known_legacy_settlement_clock_violations'):
            lines += [f"Это замороженная выборка прежнего replay: в ней отдельно обнаружено {cohort['known_legacy_settlement_clock_violations']} выходных наблюдений с received раньше ts. Интервалы описывают исходные legacy-метки, а не исправленную причинную проверку текущего кода.",'']
        for row in cohort.get('models',[]):
            lines.append(f"- Модель `{row['model']}`, версия `{row['model_version'] or 'не записана (legacy)'}`: {row['n']} меток.")
        lines.append('')
    payoff=stats['payoff_comparison']
    lines += ['## Выплата и порог безубыточности','',
        f"При равных +1R/−1R порог — 50%; при выигрыше +0,92R и проигрыше −1R — {payoff['payout_92_break_even']:.6%}.",
        f"Сценарий постоянной выплаты92% даёт {payoff['expected_net_R_at_constant_92']:+.6f}R на единицу ставки при наблюдаемой доле выигрышей.",
        'Историческая выплата по каждому прогнозу отсутствует, поэтому это не фактическая прибыль/убыток.','',
        'Отдельный DEMO-журнал старых торговых заявок: '+str(audit.get('worker_order_results',{}).get('unique_order_count'))+
            ' уникальных заявок; записанная прибыль закрытых '+str(audit.get('worker_order_results',{}).get('recorded_closed_order_profit'))+
            ' виртуальных единиц. Это другая выборка с иными ставками и отбором, её нельзя подменять статистикой всех прогнозов.',
        'Вывод «все проекты убыточны» из общей доли верных прогнозов не следует.','',
        '## Доступные сборки','',
        '| Архив | UTC сборки | night.py совпадает с текущим файлом |',
        '| --- | --- | --- |']
    for release in report['releases']:
        times=', '.join(sorted({str(row.get('built_at_utc')) for row in release.get('build_info',[])})) or 'не указано'
        target=release['critical'].get('signaldesk/night.py')
        match='да' if target and target['all_variants_match_working'] else 'нет' if target else 'нет файла'
        lines.append(f"| {release['name']} | {times} | {match} |")
    lines += ['', 'Полные SHA-256, соответствие manifest и AST-отпечатки методов доступны в provenance.json.',
              '', '## Ограничения','']+['- '+value for value in report['limitations']]
    if report.get('reconstruction_run_source_copies'):
        lines += ['', 'Замороженные исходники нового разбора сохранены отдельно; их SHA-256 не объявляется хэшем исходного запуска аудита 12:08 UTC.']
        for name,value in report['reconstruction_run_source_copies'].items():
            lines.append('- '+name+': '+value['sha256']+'; совпадает с текущим файлом: '+str(value['matches_current_file'])+'.')
    if report['current_snapshot'].get('changed_during_scan'):
        lines += ['','Исходники менялись во время проверки: '+', '.join(report['current_snapshot']['changed_during_scan'])+
                  '. Хэши относятся к моментам чтения отдельных файлов, единого атомарного снимка рабочего дерева нет.']
    return '\n'.join(lines)+'\n'


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit',type=Path,required=True);parser.add_argument('--project',type=Path,required=True)
    parser.add_argument('--releases',type=Path,required=True);parser.add_argument('--records',type=Path)
    parser.add_argument('--run-sources',type=Path)
    parser.add_argument('--output',type=Path,required=True);args=parser.parse_args(argv)
    result=build_provenance(args.audit,args.project,args.releases,args.records,args.run_sources)
    protected={args.audit.resolve()}
    if args.records:protected.add(args.records.resolve())
    if any((args.output/name).resolve() in protected for name in ('provenance.json','provenance.md')):
        raise ValueError('An output must not replace an audit input')
    args.output.mkdir(parents=True,exist_ok=True)
    (args.output/'provenance.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
    (args.output/'provenance.md').write_text(render_report(result),encoding='utf-8')
    print(json.dumps({'output':str(args.output.resolve()),'verified':result['original_audit']['verified_unique'],
                      'exact_historical_build':result['exact_historical_generator_build']},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
