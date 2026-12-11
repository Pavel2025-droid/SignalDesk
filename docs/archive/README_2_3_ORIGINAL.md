# Signal Desk 2.2 — News Risk MVP (Windows, Python 3.11+)

**Research / PAPER only.** No real trading. Pocket Option and OTC live feeds are NOT connected. News comes from a user-supplied CSV, not a live API. All sample news and quotes are synthetic.

## Launch
Extract to a NEW folder. Run `START_WINDOWS.bat`, or `python run.py`. Requires Python with tkinter; no pip dependencies. Use **Импорт котировок CSV** to load `samples/demo.csv` and **Импорт новостей CSV** to load `samples/news_demo.csv`. The sample datasets have unrelated timestamps; they demonstrate formats, not an integrated backtest.

## New in 2.2
- `news_events` SQLite table, atomic deduplicated CSV ingestion.
- News risk guard before creating a candidate signal: scheduled HIGH-impact events block the period from 120s before until 180s after; received breaking news blocks for 180s after receipt.
- Asset relevance by exact currency token or asset name (USD/EUR/etc); `ALL` applies to all assets.
- Guard returns `NO SIGNAL`, **not** a guessed news-driven direction.
- Six news-focused tests, plus earlier core tests.

## News CSV format
`event_key,scheduled_ts,published_ts,received_ts,asset_pattern,impact,title,source`
All timestamps are **Unix UTC seconds**. `published_ts` and `received_ts` are both empty for scheduled-only events. `asset_pattern` is comma-separated (e.g. `EUR,USD`) or `ALL`. `impact` is LOW, MEDIUM, or HIGH. Event keys must be stable across imports.

## Crucial backtesting caveats
- The calendar is assumed to have been known in advance. Importing a later-revised calendar into historical backtests introduces **look-ahead bias**. A production system needs `calendar_first_seen_ts`, event revisions and immutable snapshots.
- Breaking news is **not** considered before `received_ts` (publication timestamp alone is insufficient).
- Current event-asset mapping is simplistic, no validated NLP sentiment model, no real-time news provider, no historical event-revision tracking, no live synchronization, no evidence that this improves predictive performance.
- OTC prices must never be represented by Kraken or external forex prices.
- Existing core uses uncalibrated moving-average signals; do not use as real-money recommendations.

## Tests
`python -m unittest discover -s tests -v`

## Next engineering priorities
1. Add first-seen/revision-aware calendar ingestion and timestamped feed quality.
2. Licensed real-time economic calendar/news API with source provenance and UTC clock synchronization.
3. Walk-forward evaluation of news blackout policy versus baseline and confidence intervals.
4. News/asset mapping, impact surprises, and risk controls. No live orders.
5. Fix remaining paper-trade/quote-source edge cases and add Windows GUI smoke tests.

## 2.3 повторный аудит
См. `RECHECK_2_3.md`. Для корректного исторического учёта плановых событий добавьте к CSV необязательную колонку `first_seen_ts` — время, когда календарная запись действительно стала доступна системе. Без этого поля календарь не блокирует исторические сигналы, поскольку его историческая доступность не доказана. Для новой версии используется отдельная локальная БД `SignalDesk2_3`, предыдущая БД не изменяется. 21 тест пройден; Windows UI и качество прогнозов не валидированы.
