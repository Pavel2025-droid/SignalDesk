"""Offline diagnostics for the project's fixed-60-second binary settlement.

Oracle and random directions exercise a separate settlement-only benchmark;
they never bypass the frozen SMA formation guard or qualify a production model.
All quotes below are generated in memory. No project database is read or changed.
"""
from __future__ import annotations

import argparse
import json
import math
import random
import sqlite3

from .decision_quality import assess_market
from .model_validation import MODEL,MODEL_VERSION,REPLAY_RULE_VERSION,replay_predictions
from .night import Research


SCHEMA='''CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,
    PRIMARY KEY(asset,ts));
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,due REAL,
    entry_ts REAL,entry REAL,direction TEXT,status TEXT,exit REAL,outcome TEXT,model_version TEXT);
CREATE TABLE bars(asset TEXT,minute INTEGER,o REAL,h REAL,l REAL,c REAL);'''


def _finite(value):
    return type(value) in (int,float) and math.isfinite(value)


def score_binary(records,directions):
    """Grade directions against supplied entry/expiry prices, not a trading rule.

    Ties, missing prices and abstentions are separately counted. No payout/PnL,
    entry scheduling, signal eligibility or TP/SL fill is inferred here.
    """
    rows=list(records);directions=list(directions)
    if len(rows)!=len(directions):
        raise ValueError('One diagnostic direction per settlement record is required')
    counts=dict(WIN=0,LOSS=0,TIE=0,ABSTAIN=0,INVALID=0)
    labels=[]
    for row,direction in zip(rows,directions):
        entry=row.get('entry');exit_price=row.get('verified_exit')
        if not _finite(entry) or not _finite(exit_price) or entry<=0 or exit_price<=0:
            label='INVALID'
        elif exit_price==entry:
            label='TIE'
        elif direction not in ('call','put'):
            label='ABSTAIN'
        else:
            label='WIN' if ((exit_price>entry)==(direction=='call')) else 'LOSS'
        labels.append(label);counts[label]+=1
    n=counts['WIN']+counts['LOSS']
    return dict(label='settlement_only_not_strategy_validation',count=len(rows),n=n,
                wins=counts['WIN'],losses=counts['LOSS'],ties=counts['TIE'],abstentions=counts['ABSTAIN'],
                invalid=counts['INVALID'],win_rate=counts['WIN']/n if n else None,labels=labels)


def settlement_baselines(records,seed=20261128):
    """Pure benchmarks over exactly the same verified entry/expiry timestamps."""
    rows=list(records)
    oracle=[]
    for row in rows:
        entry,exit_price=row.get('entry'),row.get('verified_exit')
        oracle.append(None if not _finite(entry) or not _finite(exit_price) or entry==exit_price
                      else 'call' if exit_price>entry else 'put')
    rng=random.Random(seed)
    random_directions=[rng.choice(('call','put')) for _ in rows]
    previous=[row.get('previous_closed_direction') for row in rows]
    return dict(oracle=dict(score_binary(rows,oracle),uses_future=True,production_eligible=False),
                seeded_random=dict(score_binary(rows,random_directions),seed=seed,uses_future=False),
                previous_closed_bar=dict(score_binary(rows,previous),uses_future=False,
                    coverage_note='Only rows with explicitly supplied previous closed-bar direction are graded.'))


def previous_closed_direction(db,asset,created):
    """One-bar diagnostic baseline using only timely ticks known at formation."""
    boundary=int(created//60)*60
    rows=db.execute('''SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream'
        AND ts>=? AND ts<? AND received<=? AND received>=ts AND received-ts<=5 ORDER BY ts''',
        (asset,boundary-60,boundary,created)).fetchall()
    rows=[row for row in rows if all(_finite(value) for value in row) and row[1]>0]
    if len(rows)<2 or rows[0][0]>boundary-50 or rows[-1][0]<boundary-10:
        return None
    delta=rows[-1][1]-rows[0][1]
    return 'call' if delta>0 else 'put' if delta<0 else None


def synthetic_fixture(samples=1024,seed=20261128,*,offset=15,forced=None):
    """Build independent future signs and SMA-compatible past trends in RAM."""
    if type(samples) is not int or not 1<=samples<=8192:
        raise ValueError('Synthetic sample count must be 1..8192')
    db=sqlite3.connect(':memory:');db.executescript(SCHEMA)
    past=random.Random(seed+1);future=random.Random(seed+2)
    rows=[];base=1800000000
    for index in range(samples):
        minute=base+index*2400;created=minute+offset
        trend=past.choice((-1,1));move=future.choice((-1,1))
        if index%37==0:move=0
        if forced is not None:trend,move=forced
        for lag in range(1,31):
            start=minute-lag*60;close=100+trend*(30-lag)*.01
            for stamp,price in ((start+1,close-trend*.004),(start+59,close)):
                db.execute("INSERT INTO quotes VALUES ('EURUSD',?,?,'stream',?)",(stamp,price,stamp+.05))
        entry=100.0;exit_price=entry+move*.5;direction='call' if trend>0 else 'put'
        expected='TIE' if move==0 else 'WIN' if move==trend else 'LOSS'
        db.execute("INSERT INTO quotes VALUES ('EURUSD',?,?,'stream',?)",(created,entry,created))
        db.execute("INSERT INTO quotes VALUES ('EURUSD',?,?,'stream',?)",(created+61,exit_price,created+61.05))
        cur=db.execute('''INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction,
            status,exit,outcome,model_version) VALUES ('EURUSD',?,?,?,?,?,?,'CLOSED',?,?,?)''',
            (MODEL,created,created+60,created,entry,direction,exit_price,expected,MODEL_VERSION))
        rows.append(dict(id=cur.lastrowid,asset='EURUSD',created=created,due=created+60,entry=entry,
            entry_ts=created,direction=direction,verified_exit=exit_price,expected_outcome=expected,
            previous_closed_direction=previous_closed_direction(db,'EURUSD',created)))
    db.commit()
    return db,rows,rows[-1]['due']+2


def _replay(db,rows,now):
    return replay_predictions(db,now,window_seconds=now-rows[0]['created']+7200)


def _control(name,passed,**details):
    return dict(name=name,status='PASS' if passed else 'FAIL',**details)


def _settle(db,now):
    # Exercise the actual writer's method against the isolated in-memory fixture.
    writer=Research.__new__(Research);writer.db=db
    writer.evaluate(now)
    return db.execute('SELECT status,outcome FROM predictions ORDER BY id LIMIT 1').fetchone()


def _one(*,offset=15):
    return synthetic_fixture(1,offset=offset,forced=(1,-1))


def negative_controls():
    results=[]
    db,rows,now=_one();row=rows[0];created=row['created'];boundary=int(created//60)*60
    try:
        before=assess_market(db,'EURUSD','call',created,created,now=created+.5)
        for stamp,price in ((boundary+1,5000),(boundary+10,.01),(created+5,100000)):
            db.execute("INSERT INTO quotes VALUES ('EURUSD',?,?,'stream',?)",(stamp,price,stamp))
        db.execute("INSERT INTO bars VALUES ('EURUSD',?,1,100000,.0001,99999)",(boundary,))
        after=assess_market(db,'EURUSD','call',created,created,now=created+.5)
        keys=('closed_candle','atr14_price','trends','body_ratio','range_ratio')
        unchanged=before['eligible'] and after['eligible'] and all(before['features'][key]==after['features'][key] for key in keys)
        results.append(_control('forming_bar_and_future_ticks_cannot_change_closed_features',unchanged,
            actual_component='decision_quality.assess_market',closed_atr_before=before['features']['atr14_price'],
            closed_atr_after=after['features']['atr14_price']))
        results.append(_control('forming_price_cannot_reverse_frozen_sma_replay',len(_replay(db,rows,now)['records'])==1,
                               actual_component='model_validation.replay_predictions'))
    finally:db.close()

    db,rows,now=_one()
    try:
        db.execute('UPDATE predictions SET entry_ts=created+1')
        replay=_replay(db,rows,now)
        results.append(_control('future_entry_is_rejected',replay['excluded'].get('ENTRY_TIMESTAMP_IN_FUTURE')==1,
                               exclusions=replay['excluded']))
    finally:db.close()

    db,rows,now=_one()
    try:
        row=rows[0];db.execute('UPDATE predictions SET due=?',(int(row['created']//60)*60+59,))
        replay=_replay(db,rows,now)
        results.append(_control('same_signal_bar_expiry_is_not_a_60s_trade',replay['excluded'].get('INVALID_HORIZON')==1,
                               exclusions=replay['excluded']))
    finally:db.close()

    db,rows,now=_one()
    try:
        row=rows[0];created=row['created']
        db.execute("INSERT INTO quotes VALUES ('EURUSD',?,101,'stream',?)",(created+5,created+5))
        db.execute("INSERT INTO quotes VALUES ('EURUSD',?,99,'stream',?)",(created+10,created+10))
        db.execute("UPDATE predictions SET status='PENDING',outcome=NULL,exit=NULL")
        waiting=_settle(db,created+10)
        settled=_settle(db,row['due']+2)
        results.append(_control('intrabar_target_and_stop_excursions_do_not_settle_binary_trade',
            waiting==('PENDING',None) and settled==('CLOSED','LOSS'),before_expiry=waiting,after_expiry=settled,
            actual_component='night.Research.evaluate',note='Fixed-time binary only; no TP/SL execution rule exists.'))
    finally:db.close()

    db,rows,now=_one(offset=0)
    try:
        row=rows[0];db.execute('UPDATE quotes SET received=? WHERE ts=?',(row['created']+.2,row['created']-1))
        quality=assess_market(db,'EURUSD','call',row['created'],row['created'],now=row['created']+.5)
        replay=_replay(db,rows,now)
        results.append(_control('late_historical_receipt_cannot_complete_formation',
            not quality['eligible'] and replay['excluded'].get('INCOMPLETE_STREAM_HISTORY')==1,
            quality_reasons=quality['reason_codes'],replay_exclusions=replay['excluded']))
    finally:db.close()

    db,rows,now=_one()
    try:
        row=rows[0];due=row['due']
        db.execute('UPDATE quotes SET received=? WHERE ts=?',(due+8,due+1))
        replay=_replay(db,rows,due+20)
        db.execute("UPDATE predictions SET status='PENDING',outcome=NULL,exit=NULL")
        early=_settle(db,due+2);at_grace=_settle(db,due+15);expired=_settle(db,due+15.1)
        results.append(_control('unavailable_or_overdue_settlement_receipt_is_not_scored',
            early==('PENDING',None) and at_grace==('PENDING',None) and expired==('VOID','MISSING_QUOTE')
            and replay['excluded'].get('SETTLEMENT_NOT_KNOWN_STREAM')==1,
            early=early,grace_boundary=at_grace,expired=expired,replay_exclusions=replay['excluded']))
    finally:db.close()

    db,rows,now=_one()
    try:
        row=rows[0];due=row['due']
        db.execute('UPDATE quotes SET received=? WHERE ts=?',(due+8,due+1))
        db.execute("INSERT INTO quotes VALUES ('EURUSD',?,101,'stream',?)",(due+2,due+2))
        db.execute("UPDATE predictions SET status='PENDING',outcome=NULL,exit=NULL")
        expired=_settle(db,due+20)
        results.append(_control('late_first_settlement_is_not_skipped_to_cherry_pick_a_later_quote',
            expired==('VOID','MISSING_QUOTE'),observed=expired))
    finally:db.close()

    db,rows,now=_one()
    try:
        row=rows[0];due=row['due']
        db.execute('UPDATE quotes SET received=? WHERE ts=?',(due+.5,due+1))
        replay=_replay(db,rows,due+2)
        accepted=len(replay['records'])==1
        db.execute("UPDATE predictions SET status='PENDING',outcome=NULL,exit=NULL")
        writer=_settle(db,due+20)
        results.append(dict(name='replay_rejects_reversed_settlement_clock',
            status='KNOWN_ISSUE' if accepted else 'PASS',replay_accepted=accepted,
            writer_status=writer,note='Legacy replay accepted this reversed clock; causal-v2 must reject it without changing the strategy.'))
        results.append(_control('writer_rejects_reversed_settlement_clock',writer==('VOID','MISSING_QUOTE'),observed=writer))
    finally:db.close()
    return results


def run_selftests(samples=1024,seed=20261128):
    db,rows,now=synthetic_fixture(samples,seed)
    try:
        replay=_replay(db,rows,now)
        baselines=settlement_baselines(rows,seed)
        expected={row['created']:row['expected_outcome'] for row in rows}
        agreement=all(row['verified_outcome']==expected[row['created']] for row in replay['records'])
        ties=sum(value=='TIE' for value in expected.values())
        controls=[_control('existing_replay_matches_independent_latent_sign_labels',
            agreement and len(replay['records'])==len(rows)-ties,verified=len(replay['records']),ties=ties,
            exclusions=replay['excluded']),
            _control('future_oracle_scores_100_percent_only_as_a_settlement_benchmark',
                baselines['oracle']['win_rate']==1 and baselines['oracle']['ties']==ties,
                wins=baselines['oracle']['wins'],n=baselines['oracle']['n'],uses_future=True)]
        if baselines['oracle']['n']==0:
            controls[-1].update(status='NOT_EVALUATED',note='No non-tie settlement is present.')
        chance=baselines['seeded_random']
        controls.append(_control('seeded_random_is_approximately_chance_on_independent_synthetic_future',
            chance['win_rate'] is not None and abs(chance['win_rate']-.5)<=.06,
            wins=chance['wins'],n=chance['n'],win_rate=chance['win_rate'],expected_center=.5,tolerance=.06))
        if chance['n']<128:
            controls[-1].update(status='NOT_EVALUATED',note='At least 128 non-tie observations are needed for this coarse diagnostic.')
        controls.extend(negative_controls())
        return dict(schema_version=1,data_kind='generated_in_memory_synthetic_only',
            strategy='Frozen SMA3/10; fixed 60-second binary expiry; no TP/SL rule',
            model=MODEL,model_version=MODEL_VERSION,replay_rule_version=REPLAY_RULE_VERSION,seed=seed,samples=samples,
            baselines=baselines,controls=controls,
            all_controls_passed=all(item['status']=='PASS' for item in controls),
            known_issue_count=sum(item['status']=='KNOWN_ISSUE' for item in controls),
            failed_count=sum(item['status']=='FAIL' for item in controls),
            not_applicable=[dict(name='ATR_used_as_production_entry_or_stop',status='NOT_APPLICABLE',
                reason='ATR is a closed-bar context feature, not an input to the frozen SMA trading rule.'),
                dict(name='production_TP_SL_same_bar_fill_order',status='NOT_APPLICABLE',
                reason='The production model has fixed-time binary settlement and no TP/SL fill simulator.')],
            limitations=['Oracle reads the future intentionally and is never a deployable strategy.',
                         'Synthetic scoring checks cannot establish live profitability or calibrated probabilities.',
                         'Random benchmark uses the same entry/expiry prices; realised broker PnL is not inferred.'])
    finally:db.close()


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--samples',type=int,default=1024)
    parser.add_argument('--seed',type=int,default=20261128)
    args=parser.parse_args(argv)
    report=run_selftests(args.samples,args.seed)
    print(json.dumps(report,ensure_ascii=False,indent=2,allow_nan=False))
    return 0 if report['all_controls_passed'] else 2


if __name__=='__main__':raise SystemExit(main())
