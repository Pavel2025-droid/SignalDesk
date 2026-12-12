"""Offline diagnostics of fixed-expiry forecasts; never a trading eligibility rule.

R means one unit of stake in the binary-payout scenarios. It is not the ATR
stop-distance R of a position with TP/SL. Missing historical payouts stay missing.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone, timedelta
import argparse
import hashlib
import json
import math
from pathlib import Path
import random
import sqlite3
import statistics

from .signal_selection import is_currency_pair


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def return_summary(values):
    """Chronologically supplied additive returns, with no capital/overlap model."""
    values = list(values)
    if any(not finite(value) for value in values):
        raise ValueError('All returns must be finite')
    positive = [value for value in values if value > 0]
    negative = [value for value in values if value < 0]
    gross_profit, gross_loss = sum(positive), -sum(negative)
    equity = peak = drawdown = 0.0
    for value in values:
        equity += value
        peak = max(peak, equity)
        drawdown = max(drawdown, peak-equity)
    return dict(n=len(values), sum_r=sum(values),
                mean_r=statistics.fmean(values) if values else None,
                average_win_r=statistics.fmean(positive) if positive else None,
                average_loss_r=statistics.fmean(negative) if negative else None,
                gross_profit_r=gross_profit, gross_loss_r=gross_loss,
                profit_factor=gross_profit/gross_loss if gross_loss else None,
                profit_factor_state='finite' if gross_loss else 'no_losses' if positive else 'empty',
                max_drawdown_additive_r=drawdown,
                drawdown_scope='serial_sum_of_unit_stakes_not_a_funded_portfolio')


def fixed_expiry_outcome(entry, exit_price, direction):
    if (not finite(entry) or not finite(exit_price) or min(entry, exit_price) <= 0
            or direction not in ('call', 'put')):
        raise ValueError('Positive finite prices and call/put required')
    if entry == exit_price:
        return 'TIE'
    return 'WIN' if (exit_price > entry) == (direction == 'call') else 'LOSS'


def unit_return(outcome, payout, cost=0):
    if not finite(payout) or not 0 < payout <= 1 or not finite(cost) or cost < 0:
        raise ValueError('Payout is a ratio in (0,1]; cost is a nonnegative stake fraction')
    if outcome not in ('WIN', 'LOSS', 'TIE'):
        raise ValueError('Unknown outcome')
    return {'WIN':payout, 'LOSS':-1.0, 'TIE':0.0}[outcome]-cost


def alternate_direction_outcome(row,direction):
    """The opposite binary direction flips a known outcome at the same expiry.

    This avoids inventing an exit price when an any-copy verified label is
    available but the exported diagnostic copy has no independent exit price.
    """
    if direction not in ('call','put') or row.get('direction') not in ('call','put'):
        raise ValueError('Valid original and alternate directions are required')
    outcome=row.get('verified_outcome')
    if outcome not in ('WIN','LOSS','TIE'):raise ValueError('Verified label required')
    return outcome if direction==row['direction'] or outcome=='TIE' else {'WIN':'LOSS','LOSS':'WIN'}[outcome]


def _row_key(row):
    return tuple(row.get(k) for k in ('asset','model','created','due','entry_ts','entry','direction'))


def seeded_direction(row, seed='signaldesk_audit_baseline_v1'):
    """Stable by natural key; neither price outcome nor ordering changes its sign."""
    digest = hashlib.sha256((str(seed)+'|'+repr(_row_key(row))).encode()).digest()
    return 'call' if digest[0] & 1 else 'put'


def block_interval(rows, value, block_seconds=3600, repetitions=1000, seed=2741):
    """Exploratory block bootstrap, joint across assets within each UTC time block.

    Independence of hourly blocks is an assumption, not a proven market property.
    A diagnostic interval on selected historical records is not an OOS guarantee.
    """
    if type(block_seconds) is not int or block_seconds < 60 or type(repetitions) is not int or repetitions < 100:
        raise ValueError('Valid block duration and at least 100 replications required')
    groups = defaultdict(list)
    for row in rows:
        stamp, observation = row.get('created'), value(row)
        if finite(stamp) and finite(observation):
            groups[int(stamp//block_seconds)].append(observation)
    sums = [(sum(values),len(values)) for values in groups.values()]
    result = dict(method='exploratory_joint_time_block_bootstrap', block_seconds=block_seconds,
                  blocks=len(sums), repetitions=repetitions, seed=seed,
                  assumption='resampled_time_blocks_are_exchangeable; cross_block_dependence_not_removed',
                  selection_scope='verified_historical_subset_not_out_of_sample')
    if len(sums) < 2:
        return dict(result, lower=None, upper=None, reason='INSUFFICIENT_TIME_BLOCKS')
    generator=random.Random(seed)
    samples=[]
    for _ in range(repetitions):
        sampled=generator.choices(sums,k=len(sums))
        samples.append(sum(pair[0] for pair in sampled)/sum(pair[1] for pair in sampled))
    samples.sort()
    return dict(result,lower=samples[int(.025*(repetitions-1))],upper=samples[int(.975*(repetitions-1))])


def asset_class(symbol):
    if is_currency_pair(symbol):
        return 'FX_OTC' if symbol.endswith('_otc') else 'FX'
    return 'OTHER_UNCLASSIFIED'  # No guessed equity/index classification.


def forecast_diagnostics(rows, payout=.92, cost=0):
    """Scenario return and paired baselines on the same independently verified rows."""
    rows=sorted(rows,key=lambda row:(row['created'],str(_row_key(row))))
    usable=[row for row in rows if row.get('verified_outcome') in ('WIN','LOSS','TIE')]
    directional=[row for row in usable if row['verified_outcome']!='TIE']
    tie_rate=(len(usable)-len(directional))/len(usable) if usable else 0
    returns=[unit_return(row['verified_outcome'],payout,cost) for row in usable]
    groups={name:defaultdict(list) for name in ('direction','asset','asset_class','hour_msk','regime','confidence')}
    for row, result in zip(usable,returns):
        labels=dict(direction=row['direction'],asset=row['asset'],asset_class=asset_class(row['asset']),
                    hour_msk=datetime.fromtimestamp(row['created'],timezone(timedelta(hours=3))).strftime('%H'),
                    regime=row.get('regime') or 'UNRECORDED',confidence=row.get('confidence_bucket') or 'UNRECORDED')
        for name,label in labels.items():
            groups[name][str(label)].append(result)
    baselines={}
    for baseline in ('seeded_random_direction','previous_closed_candle_direction'):
        subset=[];strategy=[];alternative=[]
        for row in usable:
            direction=seeded_direction(row) if baseline=='seeded_random_direction' else row.get('previous_closed_direction')
            if direction not in ('call','put'):
                continue
            result=alternate_direction_outcome(row,direction)
            baseline_return=unit_return(result,payout,cost)
            strategy_return=unit_return(row['verified_outcome'],payout,cost)
            alternative.append(baseline_return);strategy.append(strategy_return)
            subset.append(dict(row,paired_return_difference=strategy_return-baseline_return))
        baselines[baseline]=dict(matched_n=len(subset),baseline=return_summary(alternative),
            strategy_same_subset=return_summary(strategy),
            paired_mean_difference_r=statistics.fmean([s-b for s,b in zip(strategy,alternative)]) if subset else None,
            paired_difference_hourly_interval=block_interval(subset,lambda row:row['paired_return_difference']),
            scope='same_entry_time_and_expiry; does_not_test_random_entry_times')
    return dict(instrument_contract='fixed_60_second_binary_expiry_no_tp_sl',
        cohort_scope='explicitly_selected_historical_price_verified_records; see report cohort',
        tie_count=len(usable)-len(directional),
        actual_historical_prediction_pnl=None,historical_payout_per_forecast_available=False,
        scenario=dict(payout_ratio=payout,cost_r_per_entry=cost,
                      break_even_win_rate=((1-tie_rate)+cost)/((1-tie_rate)*(1+payout)) if tie_rate<1 else None,
                      break_even_scope='conditional_on_non_tie_at_observed_tie_rate; cost_charged_every_entry',
                      observed_tie_rate=tie_rate,
                      assumption='constant_payout_and_unit_stake; not_observed_money'),
        returns=return_summary(returns),
        hourly_block_win_rate=block_interval(directional,lambda row:int(row['verified_outcome']=='WIN')),
        daily_block_win_rate=block_interval(directional,lambda row:int(row['verified_outcome']=='WIN'),86400),
        by={name:{label:return_summary(values) for label,values in sorted(groups[name].items())} for name in groups},
        paired_baselines=baselines,
        unavailable=['historical_forecast_payouts','forecast_commission_spread_slippage','calibrated_confidence',
                     'true_random_entry_time_baseline','prospectively_registered_out_of_sample_for_legacy_cohort'])


def order_diagnostics(rows):
    """R is recorded broker profit divided by the order's own actual DEMO stake."""
    closed=[row for row in rows if row.get('status')=='CLOSED' and finite(row.get('profit'))
            and finite(row.get('amount')) and row['amount']>0
            and finite(row['profit']/row['amount'])]
    closed.sort(key=lambda row:(row.get('closed') or row['created'],str(row.get('broker_id') or row.get('request_id'))))
    cash=return_summary(row['profit'] for row in closed)
    payouts=[row['payout'] for row in closed if finite(row.get('payout'))]
    return dict(recorded_orders=len(rows),closed_usable=len(closed),
                excluded=len(rows)-len(closed),
                recorded_profit_virtual=sum(row['profit'] for row in closed),
                returns=return_summary(row['profit']/row['amount'] for row in closed),
                recorded_cash=dict(gross_profit_virtual=cash['gross_profit_r'],gross_loss_virtual=cash['gross_loss_r'],
                    profit_factor=cash['profit_factor'],average_win_virtual=cash['average_win_r'],
                    average_loss_virtual=cash['average_loss_r'],max_drawdown_virtual=cash['max_drawdown_additive_r'],
                    scope='cumulative_settled_ledger_profit; unknown_order_and_other_account_activity_excluded'),
                recorded_payout=dict(available=len(payouts),missing=len(closed)-len(payouts),
                    minimum=min(payouts) if payouts else None,maximum=max(payouts) if payouts else None),
                scope='recorded_DEMO_orders_only; fees_not_in_ledger_cannot_be_reconstructed',
                balance_reconciliation='not_performed; account_may_include_manual_or_other_worker_orders')


def build_metrics(records_path,orders_path=None,*,cohort='strict',delta_path=None):
    if cohort not in ('strict','price-label'):raise ValueError('Unknown metric cohort')
    def selected_rows():
        db=sqlite3.connect(Path(records_path).resolve().as_uri()+'?mode=ro',uri=True)
        try:
            db.row_factory=sqlite3.Row
            fields='key_id,asset,model,created,due,entry_ts,entry,direction,prior_candle_direction,prior_bar_complete,regime_efficiency'
            if cohort=='strict':
                fields+=',verified_outcome,verified_exit';condition='independent_verified=1'
            else:
                fields+=',price_verified_outcome AS verified_outcome,NULL AS verified_exit';condition='label_independent_verified=1'
            # Do not load large evidence blobs or infer prices from a different copy.
            for row in db.execute('SELECT '+fields+' FROM forecasts WHERE '+condition+' ORDER BY created,asset,key_id'):
                yield dict(row)
        finally:db.close()
    excluded=set()
    if delta_path:
        delta=json.loads(Path(delta_path).read_text(encoding='utf-8'))
        digest=hashlib.sha256()
        with Path(records_path).open('rb') as stream:
            for chunk in iter(lambda:stream.read(1024*1024),b''):digest.update(chunk)
        if delta.get('coverage_sha256')!=digest.hexdigest():
            raise ValueError('Scoring delta is not bound to this exact frozen coverage file')
        selected=delta if cohort=='strict' else delta['price_label_delta']
        excluded={row['key_id'] for field in ('removed_keys','unresolved_keys') for row in selected.get(field,[])}
    rows=[]
    for row in selected_rows():
        if row.get('key_id') in excluded:continue
        efficiency=row.get('regime_efficiency')
        row['previous_closed_direction']=row.get('prior_candle_direction') if row.get('prior_bar_complete') else None
        row['regime']=('TREND' if efficiency>=.6 else 'RANGE' if efficiency<=.3 else 'MIXED') if finite(efficiency) else 'UNRECORDED'
        rows.append(row)
    scenarios={str(cost):forecast_diagnostics(rows,.92,cost) for cost in (0,.02,.05)}
    symmetric=return_summary(unit_return(row['verified_outcome'],1) for row in rows)
    orders=order_diagnostics(json.loads(Path(orders_path).read_text(encoding='utf-8'))) if orders_path else None
    days_msk=sorted({datetime.fromtimestamp(row['created'],timezone(timedelta(hours=3))).strftime('%Y-%m-%d') for row in rows})
    days_utc=sorted({datetime.fromtimestamp(row['created'],timezone.utc).strftime('%Y-%m-%d') for row in rows})
    return dict(at_utc=datetime.now(timezone.utc).isoformat(),records_source=str(Path(records_path).resolve()),
        rules='offline_diagnostics_only; no_strategy_parameter_selection',n=len(rows),cohort=cohort,
        observed_calendar_days_msk=days_msk,observed_calendar_days_utc=days_utc,
        causal_delta_source=str(Path(delta_path).resolve()) if delta_path else None,
        excluded_by_causal_delta=len(excluded),
        binary_payout_scenarios=scenarios,symmetric_one_to_one_scenario=symmetric,recorded_demo_orders=orders,
        limitations=[
            'Legacy verified subset is selected; whole-population performance cannot be recovered from it without assumptions.',
            'A 60-second binary contract is settled at expiry, not the first touch of a TP/SL barrier.',
            'Actual forecast payouts and additional transaction costs are not recorded; scenarios are not historical money.',
            'Regime labels use only ten complete prior minutes and fixed thresholds .3/.6; they are descriptive, not fitted filters.',
            'OTHER_UNCLASSIFIED is retained where historical instrument-type metadata is missing.',
            'Confidence was not calibrated/recorded for these forecasts; no confidence buckets are invented.',
            f'Hourly/daily bootstrap is exploratory; this cohort spans {len(days_msk)} Moscow and {len(days_utc)} UTC calendar days.',
            'Random-direction baseline uses the same forecast times; it is distinct from randomly selected entry times.',
            'Additive unit-stake drawdown is not an account drawdown or a capital requirement.',
        ])


def render_metrics(report):
    base=report['binary_payout_scenarios']['0'];returns=base['returns']
    def display(value):return 'н/д' if value is None else f'{value:.6f}'
    def percent(value):return 'н/д' if value is None else f'{value:.6%}'
    lines=['# Финансовая диагностика архивных прогнозов','',
        f"Проверенная подвыборка ({report.get('cohort','strict')}): {report['n']} записей, ничьих {base.get('tie_count',0)}. Контракт: фиксированные 60 секунд, без TP/SL.",
        'R в расчётах бинарной выплаты — одна ставка. Это не расстояние до ATR-стопа.',
        'Фактическая прибыль всей истории прогнозов неизвестна: выплаты каждого прогноза не сохранены.','',
        '| Сценарий: выплата 92% | Средний результат, R | PF | Максимальная просадка суммы, R |',
        '|---|---:|---:|---:|']
    for cost,scenario in report['binary_payout_scenarios'].items():
        result=scenario['returns']
        lines.append(f"| Издержки {cost} R/вход | {display(result['mean_r'])} | {display(result['profit_factor'])} | {display(result['max_drawdown_additive_r'])} |")
    lines+=['',f"При 92%: средний выигрыш {display(returns['average_win_r'])} R; проигрыш {display(returns['average_loss_r'])} R.",
        f"Порог безубыточности среди WIN/LOSS без дополнительных издержек: {percent(base['scenario']['break_even_win_rate'])}.",
        f"Условный симметричный 1:1: {display(report['symmetric_one_to_one_scenario']['mean_r'])} R. Это другая схема выплаты.",
        'Просадка выше относится к последовательной сумме одинаковых ставок по всем сигналам; портфель и одновременный риск не моделировались.','',
        '## Сравнение на одинаковых точках входа и экспирации','',
        '| База | Совпавшая выборка | Средний R базы | Средний R стратегии | Разность R |',
        '|---|---:|---:|---:|---:|']
    for name,data in base['paired_baselines'].items():
        lines.append(f"| {name} | {data['matched_n']} | {display(data['baseline']['mean_r'])} | {display(data['strategy_same_subset']['mean_r'])} | {display(data['paired_mean_difference_r'])} |")
    lines+=['','Случайное направление на времени прогноза не является проверкой случайного момента входа.','',
        '## Разрезы: условные 92%, без дополнительных издержек','']
    for name,groups in base['by'].items():
        lines += ['### '+name,'','| Группа | N | Средний R | PF |','|---|---:|---:|---:|']
        for label,data in groups.items():
            lines.append(f"| {label} | {data['n']} | {display(data['mean_r'])} | {display(data['profit_factor'])} |")
        lines.append('')
    if report.get('recorded_demo_orders'):
        orders=report['recorded_demo_orders'];cash=orders['recorded_cash']
        lines+=['## Отдельный журнал DEMO-заявок','',
            f"{orders['recorded_orders']} заявок; {orders['closed_usable']} CLOSED с пригодными суммами; {orders['excluded']} исключены.",
            f"Записанная прибыль: {orders['recorded_profit_virtual']:.2f} виртуальных единиц. Денежный PF {display(cash['profit_factor'])}; просадка закрытого журнала {cash['max_drawdown_virtual']:.2f}.",
            f"После нормирования на собственную ставку: средний {display(orders['returns']['mean_r'])} R; PF {display(orders['returns']['profit_factor'])}.",
            'Это другая выборка и разные ставки. Она не доказывает преимущество по всем прогнозам; неизвестная заявка и прочие операции счёта не включены.','']
    lines+=['## Ограничения','']+['- '+value for value in report['limitations']]
    return '\n'.join(lines)+'\n'


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--records',type=Path,required=True)
    parser.add_argument('--orders',type=Path)
    parser.add_argument('--cohort',choices=('strict','price-label'),default='strict')
    parser.add_argument('--delta',type=Path)
    parser.add_argument('--name',default='metrics')
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args(argv)
    if not args.name or any(char not in 'abcdefghijklmnopqrstuvwxyz0123456789_-' for char in args.name):
        parser.error('Report name must use lowercase ASCII letters, digits, underscore or hyphen')
    result=build_metrics(args.records,args.orders,cohort=args.cohort,delta_path=args.delta)
    args.output_dir.mkdir(parents=True,exist_ok=True)
    (args.output_dir/(args.name+'.json')).write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
    (args.output_dir/(args.name+'.md')).write_text(render_metrics(result),encoding='utf-8')
    print(json.dumps(dict(n=result['n'],scenario_92_mean_r=result['binary_payout_scenarios']['0']['returns']['mean_r'],output=str(args.output_dir.resolve()))))
    return 0


if __name__=='__main__':raise SystemExit(main())
