"""Diagnostic-only fitted segments and matched, pre-outcome probability scores."""
from collections import defaultdict

from . import learning_model as lm

VERSION = 'shadow_forward_six_v1'
MODELS = ('constant', 'logistic', 'regime', 'pair', 'market_fit', 'asset_fit')
CONFIG = dict(minimum=30, each_class=5, epochs=12)
LABELS = ('Частота на обучении', 'Логистическая', 'Рынок и режим', 'Пара и режим',
          'Своя модель рынка', 'Своя модель пары')


def fit(training, check):
    """No pooling of parameters across markets or across instruments."""
    groups = {'market':defaultdict(list), 'asset':defaultdict(list)}
    result = dict(version=VERSION, config=dict(CONFIG), market={}, asset={})
    for r in training:
        groups['asset'][r['asset']].append(r)
        groups['market']['otc' if r['asset'].lower().endswith('_otc') else 'regular'].append(r)
    for level, by_key in groups.items():
        for key, rows in by_key.items():
            check()
            n = len(rows)
            wins = sum(r['y'] for r in rows)
            if n < CONFIG['minimum'] or min(wins,n-wins) < CONFIG['each_class']:
                continue
            means, scales, weights, intercept, _ = lm._fit_coefficients(rows,check,CONFIG['epochs'])
            result[level][key] = dict(n=n, wins=wins, means=means, scales=scales,
                                      weights=weights, intercept=intercept)
    return result


def _local(group, x):
    if group is None:
        return None, 0
    n, wins = group['n'], group['wins']
    if (type(n) is not int or type(wins) is not int or not CONFIG['minimum']<=n<=10000
            or min(wins,n-wins)<CONFIG['each_class'] or not lm._finite(group['intercept'])
            or any(len(group[k])!=len(x) or not all(map(lm._finite,group[k]))
                   for k in ('means','scales','weights')) or min(group['scales'])<=0):
        raise ValueError('FORWARD_LOCAL_MODEL_INVALID')
    features = lm._standardize(x,group['means'],group['scales'])
    return lm._probability(group['weights'],group['intercept'],features), n


def predict(artifact, asset, x, created):
    """Inputs purposely exclude outcomes, end-of-period quotes and live selection."""
    from . import shadow_quality as sq
    if 'comparison_fit' not in artifact or created<=artifact['prospective_not_before']:
        return None
    model, frozen = artifact['model'], artifact['comparison_fit']
    if (frozen['version']!=sq.VERSION or frozen['config']!=sq.CONFIG
            or frozen['candidate_id']!=model['candidate_id'] or frozen['eligible_for_live'] is not False
            or frozen['train_fingerprint']!=model['train_fingerprint']):
        raise ValueError('FORWARD_COHORT_MISMATCH')
    row = dict(asset=asset, x=x)
    scores = dict(zip(sq.MODELS,sq._probabilities(model,frozen,row),strict=True))
    if not all(lm._finite(v) and 0<=v<=1 for v in scores.values()):
        raise ValueError('FORWARD_SCORE_INVALID')
    bounds = frozen['volatility']
    market = sq._venue(asset)
    local = frozen.get('specialists')
    if local is not None and (local['version']!=VERSION or local['config']!=CONFIG):
        raise ValueError('FORWARD_LOCAL_VERSION')
    support = {}
    for kind, key in (('market',market),('asset',asset)):
        scores[kind+'_fit'],support[kind] = _local(local[kind].get(key) if local else None,x)
    return dict(version=VERSION, market=market, regime=sq._regime(row,bounds), support=support,
                scores=scores, volatility_known=asset in bounds, eligible_for_live=False)


def schema(db):
    # Additive migration. Never create extra probabilities for older outcomes.
    db.executescript("""
        CREATE TABLE IF NOT EXISTS forward_scores(
          receipt_id INTEGER PRIMARY KEY, created REAL NOT NULL, asset TEXT NOT NULL,
          market TEXT NOT NULL, regime TEXT NOT NULL, direction TEXT NOT NULL,
          y INTEGER, payout REAL NOT NULL, constant REAL NOT NULL, logistic REAL NOT NULL,
          regime_score REAL NOT NULL, pair REAL NOT NULL, market_fit REAL, asset_fit REAL);
        CREATE INDEX IF NOT EXISTS forward_time ON forward_scores(created);
        CREATE TRIGGER IF NOT EXISTS forward_no_edit BEFORE UPDATE ON forward_scores
          BEGIN SELECT RAISE(ABORT,'immutable forecast'); END;
        CREATE TRIGGER IF NOT EXISTS forward_no_remove BEFORE DELETE ON forward_scores
          BEGIN SELECT RAISE(ABORT,'immutable forecast'); END;
    """)


def store(db, rid, p, outcome):
    if 'forward' not in p:
        return
    f = p['forward']
    db.execute('INSERT INTO forward_scores VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
               (rid,p['created'],p['asset'],f['market'],f['regime'],p['direction'],
                outcome['y'],p['payout'],*(f['scores'][k] for k in MODELS)))


def summary(db,now):
    # Each specialist is compared to the global logistic on its own supported rows.
    fields = ['count(*)','count(y)','sum(y)','count(distinct cast(created/60 as integer))']
    for name in MODELS:
        col = 'regime_score' if name=='regime' else name
        fields.extend((f'count(case when y is not null then {col} end)',
                       f'avg(({col}-y)*({col}-y))',
                       f'avg(case when {col} is not null then (logistic-y)*(logistic-y) end)',
                       f'sum(case when y is not null and {col}>=0.65 then 1 else 0 end)'))
    row = db.execute('SELECT '+','.join(fields)+' FROM forward_scores WHERE created BETWEEN ? AND ?',
                     (now-86400,now)).fetchone()
    total,n,wins,minutes = row[:4]
    results = {}
    for i,name in enumerate(MODELS):
        k=4+4*i
        support,brier,paired,above = row[k:k+4]
        results[name]=dict(n=support,brier=brier,paired_logistic_brier=paired,at65=above or 0)
    return dict(version=VERSION,as_of=now,seconds=86400,total=total,n=n,minutes=minutes,
                wins=wins or 0,losses=n-(wins or 0),ties=total-n,models=results,
                eligible_for_live=False,trading_enabled=False)


def lines(f):
    if not f:
        return []
    out=['','## Оценки до исхода · свеча 1 мин · последние 24 часа','',
         f"Проверено {f['total']}, из них без ничьих {f['n']}. Порог 65% показан без фильтра выплаты.",
         '', '| Метод | Исходы | Brier | Базовая логистическая на тех же исходах | ≥ 65% |',
         '|---|---:|---:|---:|---:|']
    for name,label in zip(MODELS,LABELS,strict=True):
        r=f['models'][name]
        def fmt(value):
            return f'{value:.6f}' if value is not None else '—'
        out.append(f"| {label} | {r['n']} | {fmt(r['brier'])} | {fmt(r['paired_logistic_brier'])} | {r['at65']} |")
    return out+['','При постоянной оценке 50% ошибка Brier равна 0,25. Чем меньше ошибка, тем лучше.']


def diagnostic(p, y):
    """Auditable properties of a miss, never an assertion of its market cause."""
    result = []
    if y is None:
        return ['tie']
    if (p['probability']>=.5)!=bool(y):
        result.append('overestimated' if not y else 'underestimated')
    if not y:
        result.append('sma_miss')
        if p['prior_direction'] and p['prior_direction']!=p['direction']:
            result.append('opposite_candle')
        if p['forward']['regime']=='volatile':
            result.append('volatile')
    if p['forward']['scores']['asset_fit'] is None:
        result.append('sparse')
    return result
