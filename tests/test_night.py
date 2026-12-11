import json
import io
from contextlib import closing,redirect_stderr
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock,patch
from types import SimpleNamespace
import time
import websocket
from signaldesk import live
from signaldesk.night import (Decoder,Research,NightSession,order_payload,write_report,
                              FrameIdleError,QuoteIdleError,SocketEofError,main)
from signaldesk.staking import ProgressionPlan


class NightResearchTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.r=Research(Path(self.tmp.name));self.addCleanup(self.r.db.close)

    def test_only_fixed_demo_orders_are_constructible(self):
        p=order_payload('EURUSD_otc','call',123,demo_verified=True)
        self.assertEqual((p['isDemo'],p['amount'],p['time']),(1,1,60))
        for amount in (1,10,20):
            with self.subTest(amount=amount):
                p=order_payload('EURUSD_otc','call',123,demo_verified=True,amount=amount)
                self.assertEqual((p['isDemo'],p['amount'],p['time']),(1,amount,60))
                self.assertIs(type(p['amount']),int)
        for amount in (True,False,1.0,10.0,20.0,0,2,11,19,21):
            with self.subTest(rejected_amount=repr(amount)),self.assertRaises(ValueError):
                order_payload('EURUSD_otc','call',123,demo_verified=True,amount=amount)
        for horizon in (True,60.0,0,59,61,120):
            with self.subTest(rejected_horizon=repr(horizon)),self.assertRaises(ValueError):
                order_payload('EURUSD_otc','call',123,demo_verified=True,horizon=horizon)
        for amount in (1,10,20):
            with self.subTest(non_demo_amount=amount),self.assertRaises(ValueError):
                order_payload('EURUSD_otc','call',123,demo_verified=False,amount=amount)
        with self.assertRaises(ValueError):order_payload('unknown','call',123,demo_verified=True)

    def test_order_requires_funds_and_commits_intent_before_send(self):
        for stake in (10,20):
            with self.subTest(stake=stake):
                folder=Path(self.tmp.name)/str(stake)
                n=NightSession('unused',folder,3000,True,1,stake=stake)
                self.addCleanup(n.research.db.close)
                self.assertEqual(n.stake,stake)
                n.demo_verified=True;n.opened={};n.socket=Mock()
                n.catalog={'EURUSD_otc':{'available':True,'time60':True,'payout':92}}
                n.latest={'EURUSD_otc':{'ts':1000,'price':1.1}}
                n.research.signal=Mock(return_value={'direction':'call'})
                for balance in (0,1,stake/2,stake-.01):
                    with self.subTest(balance=balance):
                        n.balance=balance;n.maybe_trade(1000)
                        n.socket.send.assert_not_called()
                        self.assertEqual(n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],0)

                def assert_durable_intent(frame):
                    event,payload=json.loads(frame[2:])
                    self.assertEqual(event,'openOrder')
                    self.assertEqual((payload['amount'],payload['isDemo'],payload['time']),(stake,1,60))
                    with closing(sqlite3.connect(folder/'analysis.sqlite3')) as observer:
                        row=observer.execute('SELECT request_id,amount,horizon,status FROM demo_orders').fetchone()
                    self.assertEqual(row,(payload['requestId'],stake,60,'INTENT'))
                n.socket.send.side_effect=assert_durable_intent
                n.balance=stake;n.maybe_trade(1000)
                n.socket.send.assert_called_once()
                self.assertEqual(n.research.db.execute('SELECT amount,status FROM demo_orders').fetchone(),(stake,'INTENT'))

    def test_configured_payout_floor_blocks_below_and_allows_exact_threshold(self):
        n=NightSession('unused',Path(self.tmp.name)/'payout',3000,True,1,min_payout=92)
        self.addCleanup(n.research.db.close)
        n.demo_verified=True;n.balance=50000;n.opened={};n.socket=Mock()
        n.catalog={'EURUSD_otc':{'available':True,'time60':True,'payout':91.99}}
        n.latest={'EURUSD_otc':{'ts':1000,'price':1.1}}
        n.research.signal=Mock(return_value={'direction':'call'})
        n.maybe_trade(1000)
        n.socket.send.assert_not_called()
        self.assertEqual(n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],0)
        n.catalog['EURUSD_otc']['payout']=92
        n.maybe_trade(1000)
        n.socket.send.assert_called_once()
        self.assertEqual(n.research.db.execute('SELECT payout,status FROM demo_orders').fetchone(),(92,'INTENT'))
        n.checkpoint()
        self.assertEqual(json.loads((n.research.folder/'status.json').read_text())['min_payout'],92)

    def test_invalid_payout_floor_is_rejected_before_creating_session(self):
        folder=Path(self.tmp.name)/'invalid-payout'
        for minimum in (float('nan'),float('inf'),float('-inf'),-1,100.01,True,'92'):
            with self.subTest(minimum=minimum),self.assertRaises(ValueError):
                NightSession('unused',folder,3000,min_payout=minimum)
        self.assertFalse(folder.exists())

    def test_cli_rejects_nan_payout_before_starting_session(self):
        argv=['night','--har','unused','--folder',str(Path(self.tmp.name)/'bad-cli'),
              '--deadline',str(time.time()+1000),'--min-payout','nan']
        with patch('sys.argv',argv),redirect_stderr(io.StringIO()) as errors,self.assertRaises(SystemExit) as stopped:
            main()
        self.assertEqual(stopped.exception.code,2)
        self.assertIn('--min-payout',errors.getvalue())
        self.assertFalse((Path(self.tmp.name)/'bad-cli').exists())

    def test_unknown_send_is_not_retried(self):
        for stake in (10,20):
            with self.subTest(stake=stake):
                n=NightSession('unused',Path(self.tmp.name)/str(stake),3000,True,1,stake=stake)
                self.addCleanup(n.research.db.close)
                n.demo_verified=True;n.balance=stake;n.opened={};n.socket=Mock()
                n.socket.send.side_effect=OSError('simulated send failure')
                n.catalog={'EURUSD_otc':{'available':True,'time60':True,'payout':92}}
                n.latest={'EURUSD_otc':{'ts':1000,'price':1.1}}
                n.research.signal=Mock(return_value={'direction':'call'})
                with self.assertRaises(OSError):n.maybe_trade(1000)
                self.assertEqual(n.research.db.execute('SELECT amount,status FROM demo_orders').fetchone(),(stake,'INTENT'))
                n.maybe_trade(1200)
                n.socket.send.assert_called_once()
                self.assertTrue(n.trading_halted)
                self.assertEqual(n.research.db.execute('SELECT amount,status FROM demo_orders').fetchone(),(stake,'UNKNOWN'))

    def test_ack_amount_matches_saved_order_even_when_session_stake_changes(self):
        for amount,stake in ((1,10),(10,1),(1,20),(10,20),(20,1),(20,10)):
            with self.subTest(saved_amount=amount,session_stake=stake):
                folder=Path(self.tmp.name)/f'{amount}-{stake}'
                n=NightSession('unused',folder,3000,stake=stake)
                self.addCleanup(n.research.db.close)
                n.opened={'demo-id':{}}
                n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status) "
                    "VALUES(1,'EURUSD_otc','call',?,1000,60,'INTENT')",(amount,))
                n.research.db.commit()
                n.handle_deal({'requestId':1,'id':'demo-id','asset':'EURUSD_otc','amount':amount,'openPrice':1.1})
                self.assertEqual(n.research.db.execute('SELECT amount,status FROM demo_orders').fetchone(),(amount,'OPEN'))
                n.handle_deal({'id':'demo-id','asset':'EURUSD_otc','amount':amount,'profit':amount*.89},True)
                self.assertEqual(n.research.db.execute('SELECT amount,status,profit FROM demo_orders').fetchone(),
                                 (amount,'CLOSED',amount*.89))
                self.assertFalse(n.trading_halted)
                self.assertEqual(n.opened,{})

    def test_mismatched_ack_amount_halts_without_changing_saved_order(self):
        for amount,received in ((1,10),(10,1),(1,20),(10,20),(20,1),(20,10)):
            for closed in (False,True):
                with self.subTest(saved_amount=amount,ack_amount=received,closed=closed):
                    folder=Path(self.tmp.name)/f'{amount}-{received}-{closed}'
                    n=NightSession('unused',folder,3000,stake=received)
                    self.addCleanup(n.research.db.close)
                    status='OPEN' if closed else 'INTENT'
                    n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,broker_id) "
                        "VALUES(1,'EURUSD_otc','call',?,1000,60,?,'demo-id')",(amount,status))
                    n.research.db.commit()
                    n.handle_deal({'requestId':1,'id':'demo-id','asset':'EURUSD_otc','amount':received,'profit':.89},closed)
                    self.assertTrue(n.trading_halted)
                    self.assertEqual(n.research.db.execute('SELECT amount,status,profit FROM demo_orders').fetchone(),
                                     (amount,status,None))
                    self.assertEqual(n.research.db.execute('SELECT code FROM events').fetchone(),('DEMO_ACK_MISMATCH',))

    def test_binary_balance_and_heartbeat(self):
        d=Decoder()
        self.assertEqual(d.feed('451-["successupdateBalance",{"_placeholder":true,"num":0}]'),[])
        self.assertEqual(d.feed('2'),[])
        self.assertEqual(d.feed(b'{"isDemo":1,"balance":50000}'),
                         [('successupdateBalance',{'isDemo':1,'balance':50000})])

    def test_bars_deduplicate_and_preserve_intrasecond_extremes(self):
        quotes=[{'asset':'EURUSD_otc','ts':t,'raw_ts':t+7200,'price':p,'kind':'stream'}
                for t,p in ((1000.9,1.2),(1000.1,1.1),(1000.5,1.4))]
        self.r.add(quotes,1001);self.r.add(quotes,1002)
        self.assertEqual(self.r.db.execute('SELECT o,h,l,c,n FROM bars').fetchone(),(1.1,1.4,1.1,1.2,3))

    def test_stream_promotes_history_with_actual_receipt_and_rebuilds_bar(self):
        def q(ts, price, kind):
            return dict(asset='EURUSD',ts=ts,raw_ts=ts+7200,price=price,kind=kind)
        self.r.add([q(1000.1,50,'history'),q(1000.5,2,'history'),q(1000.9,1,'history')],1001)
        self.r.add([q(1000.1,1.5,'stream'),q(1000.5,2.5,'stream')],1002)
        self.assertEqual(self.r.db.execute('SELECT ts,price,kind,received,raw_ts FROM quotes ORDER BY ts').fetchall(),
            [(1000.1,1.5,'stream',1002,8200.1),(1000.5,2.5,'stream',1002,8200.5),
             (1000.9,1,'history',1001,8200.9)])
        self.assertEqual(self.r.db.execute('SELECT o,h,l,c,n FROM bars').fetchone(),(1.5,2.5,1,1,3))
        self.assertEqual(self.r.total_quotes,3)
        self.r.add([q(1000.1,99,'history'),q(1000.1,88,'stream')],1003)
        self.assertEqual(self.r.db.execute('SELECT price,received FROM quotes WHERE ts=1000.1').fetchone(),(1.5,1002))
        self.assertEqual(self.r.db.execute('SELECT o,h,l,c,n FROM bars').fetchone(),(1.5,2.5,1,1,3))

    def test_promoted_stream_can_settle_but_history_receipt_cannot_backdate_it(self):
        q=dict(asset='EURUSD',ts=1061,raw_ts=8261,price=101,kind='history')
        self.r.db.execute('''INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction)
            VALUES ('EURUSD','sma3_10_frozen',1000,1060,1000,100,'call')''')
        self.r.db.commit()
        self.r.add([q],1061)
        self.r.evaluate(1062)
        self.assertEqual(self.r.db.execute('SELECT status FROM predictions').fetchone(),('PENDING',))
        self.r.add([dict(q,kind='stream')],1063)
        self.r.evaluate(1062)
        self.assertEqual(self.r.db.execute('SELECT status FROM predictions').fetchone(),('PENDING',))
        self.r.evaluate(1063)
        self.assertEqual(self.r.db.execute('SELECT status,outcome FROM predictions').fetchone(),('CLOSED','WIN'))

    def test_failed_quote_transaction_preserves_run_counter_and_history(self):
        self.r.db.execute("CREATE TRIGGER reject_bad BEFORE INSERT ON quotes WHEN NEW.asset='BAD' "
                          "BEGIN SELECT RAISE(ABORT,'test rejection'); END")
        self.r.db.commit()
        first=dict(asset='EURUSD',ts=1000,raw_ts=8200,price=1,kind='stream')
        with self.assertRaises(sqlite3.IntegrityError):
            self.r.add([first,dict(first,asset='BAD')],1001)
        self.assertEqual(self.r.total_quotes,0)
        self.assertEqual(self.r.db.execute('SELECT COUNT(*) FROM quotes').fetchone(),(0,))
        self.assertEqual(self.r.db.execute('SELECT COUNT(*) FROM bars').fetchone(),(0,))

    def test_prediction_is_created_before_outcome_and_no_future_candles(self):
        qs=[{'asset':'EURUSD_otc','ts':t,'raw_ts':t+7200,'price':1+t/10000,'kind':'stream'}
            for t in range(600,1261,60)]
        self.r.add(qs,1261)
        self.r.predict({'EURUSD_otc':{'ts':1260,'price':1.126}},1261)
        row=self.r.db.execute('SELECT created,due,status FROM predictions').fetchone()
        self.assertEqual(row,(1261,1321,'PENDING'))
        self.r.add([{'asset':'EURUSD_otc','ts':1321.5,'raw_ts':8521.5,'price':1.2,'kind':'stream'}],1322)
        self.r.evaluate(1322)
        self.assertEqual(self.r.db.execute('SELECT status,outcome FROM predictions').fetchone(),('CLOSED','WIN'))

    def test_settlement_cannot_use_unknown_or_late_first_point_or_skip_to_later_price(self):
        self.r.db.execute('''INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction)
            VALUES ('EURUSD','sma3_10_frozen',1000,1060,1000,100,'call')''')
        self.r.db.execute("INSERT INTO quotes VALUES ('EURUSD',1061,101,'stream',1068,1061)")
        self.r.db.execute("INSERT INTO quotes VALUES ('EURUSD',1062,99,'stream',1062,1062)")
        self.r.db.commit()
        self.r.evaluate(1062)
        self.assertEqual(self.r.db.execute('SELECT status,outcome FROM predictions').fetchone(),('PENDING',None))
        self.r.evaluate(1075)
        self.assertEqual(self.r.db.execute('SELECT status FROM predictions').fetchone()[0],'PENDING')
        self.r.evaluate(1075.1)
        self.assertEqual(self.r.db.execute('SELECT status,outcome FROM predictions').fetchone(),('VOID','MISSING_QUOTE'))

    def test_settlement_requires_causal_quote_clock_and_asof_availability(self):
        self.r.db.execute('''INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction)
            VALUES ('EURUSD','sma3_10_frozen',1000,1060,1000,100,'call')''')
        self.r.db.execute("INSERT INTO quotes VALUES ('EURUSD',1064,101,'stream',1061,1064)")
        self.r.db.commit()
        self.r.evaluate(1062)
        self.assertEqual(self.r.db.execute('SELECT status FROM predictions').fetchone()[0],'PENDING')
        self.r.evaluate(1076)
        self.assertEqual(self.r.db.execute('SELECT status FROM predictions').fetchone()[0],'VOID')

    def test_invalid_settlement_price_never_becomes_a_win_or_loss(self):
        for price in (0,-1,float('nan'),float('inf'),float('-inf')):
            with self.subTest(price=price):
                self.r.db.execute('DELETE FROM predictions');self.r.db.execute('DELETE FROM quotes')
                self.r.db.execute('''INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction)
                    VALUES ('EURUSD','sma3_10_frozen',1000,1060,1000,100,'call')''')
                self.r.db.execute("INSERT INTO quotes VALUES ('EURUSD',1061,?,'stream',1061,1061)",(price,))
                self.r.db.commit();self.r.evaluate(1076)
                self.assertEqual(self.r.db.execute('SELECT status,outcome FROM predictions').fetchone(),('VOID','MISSING_QUOTE'))

    def test_restart_preserves_prediction_minute_without_duplicate_signal(self):
        qs=[{'asset':'EURUSD_otc','ts':t,'raw_ts':t+7200,'price':1+t/10000,'kind':'stream'}
            for t in range(600,1261,60)]
        self.r.add(qs,1261)
        self.r.predict({'EURUSD_otc':{'ts':1260,'price':1.126}},1261)
        restored=Research(self.tmp.name);self.addCleanup(restored.db.close)
        self.assertEqual(restored.last_signal_minute,21)
        restored.predict({'EURUSD_otc':{'ts':1262,'price':1.127}},1263)
        self.assertEqual(restored.db.execute('SELECT COUNT(*) FROM predictions').fetchone()[0],1)
        restored.add([{'asset':'EURUSD_otc','ts':1320,'raw_ts':8520,'price':1.132,'kind':'stream'}],1321)
        restored.predict({'EURUSD_otc':{'ts':1320,'price':1.132}},1321)
        self.assertEqual(restored.db.execute('SELECT created FROM predictions ORDER BY created').fetchall(),
                         [(1261,),(1321,)])

    def test_fresh_quote_cannot_revive_a_signal_from_stale_contiguous_bars(self):
        # Ten old bars are contiguous, but the previous closed minute is missing.
        # A fresh quote after reconnection must not turn that old trend into a signal.
        qs=[{'asset':'EURUSD_otc','ts':t,'raw_ts':t+7200,'price':1+t/10000,'kind':'stream'}
            for t in range(600,1141,60)]
        qs.append({'asset':'EURUSD_otc','ts':1260,'raw_ts':8460,'price':1.126,'kind':'stream'})
        self.r.add(qs,1261)
        self.assertIsNone(self.r.signal('EURUSD_otc',1261))
        self.r.predict({'EURUSD_otc':{'ts':1260,'price':1.126}},1261)
        self.assertEqual(self.r.db.execute('SELECT COUNT(*) FROM predictions').fetchone()[0],0)

    def test_real_balance_blocks_demo_sends(self):
        n=NightSession('unused',self.tmp.name,3000,True,1);self.addCleanup(n.research.db.close)
        n.socket=Mock();n.handle('successupdateBalance',{'isDemo':0,'balance':50000},1000)
        n.maybe_trade(1001)
        n.socket.send.assert_not_called();self.assertFalse(n.demo_verified)

    def test_durable_intent_prevents_retry_after_unknown_send(self):
        n=NightSession('unused',self.tmp.name,3000,True,1);self.addCleanup(n.research.db.close)
        n.demo_verified=True;n.balance=50000;n.opened={};n.socket=Mock()
        n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status) "
            "VALUES(1,'EURUSD_otc','call',1,1000,60,'INTENT')");n.research.db.commit()
        n.maybe_trade(1200);n.socket.send.assert_not_called();self.assertTrue(n.trading_halted)

    def test_broker_close_uses_actual_profit_and_report_contains_no_session(self):
        n=NightSession('unused',self.tmp.name,3000);self.addCleanup(n.research.db.close)
        n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status) "
            "VALUES(1,'EURUSD_otc','call',1,1000,60,'INTENT')");n.research.db.commit()
        n.handle_deal({'requestId':1,'id':'test-id','asset':'EURUSD_otc','amount':1,'openPrice':1.1})
        n.handle_deal({'id':'test-id','asset':'EURUSD_otc','amount':1,'profit':-.99,'closePrice':1.0},True)
        self.assertEqual(n.research.db.execute('SELECT status,profit FROM demo_orders').fetchone(),('CLOSED',-.99))
        write_report(self.tmp.name,n.research.db)
        self.assertNotIn('session',Path(self.tmp.name,'report.md').read_text(encoding='utf-8'))

    def test_report_accepts_read_only_database_with_or_without_progression(self):
        path=Path(self.tmp.name)/'analysis.sqlite3'
        for progressive in (False,True):
            with self.subTest(progressive=progressive):
                if progressive:ProgressionPlan(self.r.db,enabled=True)
                with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as readonly:
                    before=readonly.execute('SELECT name,sql FROM sqlite_master ORDER BY name').fetchall()
                    write_report(self.tmp.name,readonly)
                    self.assertEqual(readonly.execute('SELECT name,sql FROM sqlite_master ORDER BY name').fetchall(),before)
                self.assertTrue(Path(self.tmp.name,'report.md').is_file())

    def test_opened_position_blocks_additional_orders(self):
        n=NightSession('unused',self.tmp.name,3000,True,10);self.addCleanup(n.research.db.close)
        n.demo_verified=True;n.balance=50000;n.opened={'existing':{}};n.socket=Mock()
        n.maybe_trade(1000)
        n.socket.send.assert_not_called()

    def test_demo_ack_uses_locked_payout_and_close_removes_open_position(self):
        n=NightSession('unused',self.tmp.name,3000);self.addCleanup(n.research.db.close)
        n.opened={'demo-id':{}}
        n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,payout) "
            "VALUES(1,'EURUSD','call',1,1000,60,'INTENT',92)");n.research.db.commit()
        n.handle_deal({'requestId':1,'id':'demo-id','asset':'EURUSD','amount':1,'percentProfit':70})
        self.assertEqual(n.research.db.execute('SELECT payout FROM demo_orders').fetchone()[0],70)
        n.handle_deal({'id':'demo-id','profit':.7},True)
        self.assertEqual(n.opened,{})

    def test_delayed_open_ack_cannot_reopen_closed_order(self):
        n=NightSession('unused',self.tmp.name,3000);self.addCleanup(n.research.db.close)
        n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,broker_id,profit) "
            "VALUES(1,'EURUSD','call',1,1000,60,'CLOSED','closed-demo',.89)");n.research.db.commit()
        n.handle_deal({'id':'closed-demo','asset':'EURUSD','amount':1,'openPrice':1.2})
        self.assertEqual(n.research.db.execute('SELECT status,profit FROM demo_orders').fetchone(),('CLOSED',.89))

    def test_lost_close_ages_open_order_to_unknown_even_when_opened_map_nonempty(self):
        n=NightSession('unused',self.tmp.name,3000,True,10);self.addCleanup(n.research.db.close)
        n.opened={'broker-id':{}}
        n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status) "
            "VALUES(1,'EURUSD','call',1,1000,60,'OPEN')");n.research.db.commit()
        n.maybe_trade(1101)
        self.assertTrue(n.trading_halted)
        self.assertEqual(n.research.db.execute('SELECT status FROM demo_orders').fetchone()[0],'UNKNOWN')

    def test_reconnect_failures_reset_only_after_sustained_fresh_session(self):
        for duration,quote_age,expected_calls,expected_state in (
                (120,60,21,'finished'),(120,61,20,'failed'),
                (119,0,20,'failed'),(0,None,20,'failed')):
            with self.subTest(duration=duration,quote_age=quote_age):
                n=NightSession('unused',Path(self.tmp.name)/f'{duration}-{quote_age}',10000)
                self.addCleanup(n.research.db.close)
                n.checkpoint=Mock()
                clock=[1000.0];calls=[0]
                def simulated_session():
                    calls[0]+=1
                    if calls[0]==21:return
                    clock[0]+=duration if calls[0]==20 else 1
                    n.latest=({'EURUSD_otc':{'ts':clock[0]-quote_age}}
                              if calls[0]==20 and quote_age is not None else {})
                    raise live.TransportError()
                def advance_clock(seconds):clock[0]+=seconds
                n.session=Mock(side_effect=simulated_session)
                with patch('signaldesk.night.time.time',side_effect=lambda:clock[0]), \
                     patch('signaldesk.night.time.monotonic',side_effect=lambda:clock[0]), \
                     patch('signaldesk.night.time.sleep',side_effect=advance_clock), \
                     patch('signaldesk.night.write_report') as report:
                    n.run()
                self.assertEqual(calls[0],expected_calls)
                self.assertEqual(n.state,expected_state)
                report.assert_called_once()

    def test_heartbeat_without_quotes_does_not_keep_stalled_session_alive(self):
        n=NightSession('unused',self.tmp.name,time.time()+1000);self.addCleanup(n.research.db.close)
        n._last_checkpoint=time.time()
        row=[0]*19;row[1]='EURUSD_otc';row[2]='EUR/USD OTC';row[3]='currency';row[14]=True;row[15]=[{'time':60}]
        messages=iter(['0{}','40{}','42'+json.dumps(['updateAssets',[row]]),'42["successauth",{}]'])
        clock=[0]
        sock=Mock()
        def receive():
            clock[0]+=2
            return next(messages,'2')
        sock.recv.side_effect=receive
        config=SimpleNamespace(url='wss://demo-api-eu.po.market/socket.io/',origin='https://pocketoption.com',
                               user_agent='test',auth='42["auth",{"isDemo":1}]')
        with patch('signaldesk.night.live.configuration',return_value=config), \
             patch('signaldesk.night.websocket.create_connection',return_value=sock), \
             patch('signaldesk.night.time.monotonic',side_effect=lambda:clock[0]):
            with self.assertRaises(QuoteIdleError) as caught:n.session()
        self.assertIs(type(caught.exception),QuoteIdleError)
        self.assertGreaterEqual(clock[0],45)
        sent=[call.args[0] for call in sock.send.call_args_list]
        self.assertIn(['subscribeSymbol','EURUSD_otc'],
                      [json.loads(frame[2:]) for frame in sent if frame.startswith('42')])
        self.assertIn('3',sent)
        sock.close.assert_called_once_with(timeout=0)
        self.assertIsNone(n.socket)

    def test_minute_maintenance_commits_buffer_before_prediction(self):
        n=NightSession('unused',self.tmp.name,1500);self.addCleanup(n.research.db.close)
        n._last_checkpoint=1259
        n.research.add([{'asset':'EURUSD_otc','ts':t,'raw_ts':t+7200,
                         'price':1+t/10000,'kind':'stream'} for t in range(600,1141,60)],1259)
        row=NightMarketCatalogueTests.asset_row()
        frames=iter([(1259,'42'+json.dumps(['updateAssets',[row]])),
                     (1259,'42["successauth",{}]'),
                     (1259.8,'42'+json.dumps(['updateStream',[['EURUSD_otc',8400,1.12]]])),
                     (1260.2,'42'+json.dumps(['updateStream',[['EURUSD_otc',8460,1.126]]])),
                     (1260.2,'')])
        clock=[1259.0];sock=Mock()
        def receive():
            clock[0],frame=next(frames)
            return frame
        sock.recv.side_effect=receive
        config=SimpleNamespace(url='wss://demo-api-eu.po.market/socket.io/',origin='https://pocketoption.com',
                               user_agent='test',auth='42["auth",{"isDemo":1}]')
        predict=n.research.predict
        def assert_committed_before_prediction(latest,now):
            if now>=1260:
                with closing(sqlite3.connect(Path(self.tmp.name)/'analysis.sqlite3')) as observer:
                    self.assertEqual(observer.execute('SELECT c FROM bars WHERE minute=1200').fetchone(),(1.12,))
            predict(latest,now)
        with patch('signaldesk.night.live.configuration',return_value=config), \
             patch('signaldesk.night.websocket.create_connection',return_value=sock), \
             patch('signaldesk.night.time.time',side_effect=lambda:clock[0]), \
             patch('signaldesk.night.time.monotonic',side_effect=lambda:clock[0]), \
             patch.object(n.research,'predict',side_effect=assert_committed_before_prediction):
            with self.assertRaises(SocketEofError):n.session()
        self.assertEqual(n.research.db.execute('SELECT created,entry_ts FROM predictions').fetchall(),
                         [(1260.2,1260)])

    def test_receive_timeouts_raise_frame_idle_after_authentication(self):
        n=NightSession('unused',self.tmp.name,time.time()+1000)
        self.addCleanup(n.research.db.close)
        n._last_checkpoint=time.time()
        messages=iter(['0{}','40{}','42["successauth",{}]'])
        clock=[0]
        sock=Mock()
        def receive():
            clock[0]+=2
            try:return next(messages)
            except StopIteration:raise websocket.WebSocketTimeoutException('simulated receive timeout')
        sock.recv.side_effect=receive
        config=SimpleNamespace(url='wss://demo-api-eu.po.market/socket.io/',origin='https://pocketoption.com',
                               user_agent='test',auth='42["auth",{"isDemo":1}]')
        with patch('signaldesk.night.live.configuration',return_value=config), \
             patch('signaldesk.night.websocket.create_connection',return_value=sock), \
             patch('signaldesk.night.time.monotonic',side_effect=lambda:clock[0]):
            with self.assertRaises(FrameIdleError) as caught:n.session()
        self.assertIs(type(caught.exception),FrameIdleError)
        self.assertGreater(clock[0]-6,40)
        self.assertGreater(sock.recv.call_count,3)
        sock.close.assert_called_once_with(timeout=0)
        self.assertIsNone(n.socket)

    def test_empty_frames_raise_socket_eof_and_close_transport(self):
        for empty in ('',b'',None):
            with self.subTest(empty=repr(empty)):
                folder=Path(self.tmp.name)/type(empty).__name__
                n=NightSession('unused',folder,time.time()+1000)
                self.addCleanup(n.research.db.close)
                n._last_checkpoint=time.time()
                sock=Mock()
                sock.recv.side_effect=['0{}','40{}','42["successauth",{}]',empty]
                config=SimpleNamespace(url='wss://demo-api-eu.po.market/socket.io/',origin='https://pocketoption.com',
                                       user_agent='test',auth='42["auth",{"isDemo":1}]')
                with patch('signaldesk.night.live.configuration',return_value=config), \
                     patch('signaldesk.night.websocket.create_connection',return_value=sock):
                    with self.assertRaises(SocketEofError) as caught:n.session()
                self.assertIs(type(caught.exception),SocketEofError)
                self.assertEqual(sock.recv.call_count,4)
                sock.close.assert_called_once_with(timeout=0)
                self.assertIsNone(n.socket)

    def test_run_records_transport_failure_type_without_message(self):
        for error_type in (FrameIdleError,QuoteIdleError,SocketEofError):
            with self.subTest(error_type=error_type.__name__):
                self.assertTrue(issubclass(error_type,live.TransportError))
                n=NightSession('unused',Path(self.tmp.name)/error_type.__name__,10000)
                self.addCleanup(n.research.db.close)
                n.checkpoint=Mock()
                n.research.event=Mock()
                n.session=Mock(side_effect=[error_type('simulated payload must not be logged'),None])
                clock=[1000.0]
                def advance_clock(seconds):clock[0]+=seconds
                with patch('signaldesk.night.time.time',side_effect=lambda:clock[0]), \
                     patch('signaldesk.night.time.monotonic',side_effect=lambda:clock[0]), \
                     patch('signaldesk.night.time.sleep',side_effect=advance_clock), \
                     patch('signaldesk.night.write_report'):
                    n.run()
                n.research.event.assert_called_once_with('SESSION_'+error_type.__name__)
                self.assertEqual(n.session.call_count,2)
                self.assertEqual(n.state,'finished')


class NightMarketCatalogueTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.n=NightSession('unused',self.tmp.name,3000)
        self.addCleanup(self.n.research.db.close)
        self.n.connection_epoch=900

    @staticmethod
    def asset_row(symbol='EURUSD_otc',payout=92,available=True,time60=True):
        row=[0]*19
        row[1]=symbol;row[2]='PRIVATE LABEL NOT PERSISTED';row[3]='currency'
        row[5]=payout;row[6]={'session':'NEVER STORE THIS'}
        row[14]=available;row[15]=[{'time':60}] if time60 else [{'time':30}]
        return row

    def snapshot(self):
        return self.n.research.db.execute('SELECT * FROM market_assets ORDER BY asset').fetchall()

    def changes(self):
        return self.n.research.db.execute('SELECT rowid,* FROM asset_payout_events ORDER BY rowid').fetchall()

    def test_catalogue_is_sanitized_and_visible_to_readonly_consumers(self):
        rows=[self.asset_row(),self.asset_row('GBPUSD',87.5,False,False)]
        self.n.handle('updateAssets',rows,1000)
        with closing(sqlite3.connect((Path(self.tmp.name)/'analysis.sqlite3').as_uri()+'?mode=ro',uri=True)) as observer:
            self.assertEqual(observer.execute('SELECT * FROM market_assets ORDER BY asset').fetchall(),
                             [('EURUSD_otc',92,1,1,1000,900),('GBPUSD',87.5,0,0,1000,900)])
            self.assertEqual([r[1] for r in observer.execute('PRAGMA table_info(market_assets)')],
                             ['asset','payout','available','time60','updated','connection_epoch'])
            persisted=repr(observer.execute('SELECT * FROM asset_payout_events').fetchall())
            self.assertNotIn('PRIVATE LABEL',persisted)
            self.assertNotIn('NEVER STORE',persisted)
        self.assertEqual(self.n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],0)

    def test_invalid_payouts_are_unknown_and_malformed_snapshot_does_not_replace_valid_one(self):
        for value in (True,False,'92',None,float('nan'),float('inf'),-1,101):
            with self.subTest(payout=repr(value)):
                self.n.handle('updateAssets',[self.asset_row(payout=value)],1000)
                self.assertIsNone(self.snapshot()[0][1])
        self.n.handle('updateAssets',[self.asset_row()],1001)
        saved=self.snapshot();events=self.changes()
        invalid=self.asset_row('UNSAFE SYMBOL')
        with self.assertRaises(live.ProtocolError):
            self.n.handle('updateAssets',[self.asset_row(payout=70),invalid],1002)
        self.assertEqual(self.snapshot(),saved)
        self.assertEqual(self.changes(),events)
        self.assertEqual(self.n.catalog['EURUSD_otc']['payout'],92)

    def test_only_real_observations_refresh_snapshot_and_history_retains_recovered_dip(self):
        for now,payout in ((1000,92),(1001,92),(1002,80),(1003,92)):
            self.n.handle('updateAssets',[self.asset_row(payout=payout)],now)
        self.assertEqual(self.snapshot(),[('EURUSD_otc',92,1,1,1003,900)])
        self.assertEqual(self.changes(),[(1,'EURUSD_otc',1000,92,1,1),
                                         (2,'EURUSD_otc',1002,80,1,1),
                                         (3,'EURUSD_otc',1003,92,1,1)])
        self.n.handle('successauth',{},1100)
        self.n.checkpoint()
        self.assertEqual(self.snapshot()[0][4],1003)
        self.assertEqual(len(self.changes()),3)

    def test_full_snapshot_replacement_records_unavailable_and_time60_changes(self):
        self.n.handle('updateAssets',[self.asset_row(),self.asset_row('GBPUSD')],1000)
        self.n.handle('updateAssets',[self.asset_row(payout=92,available=False,time60=False)],1001)
        self.assertEqual(self.snapshot(),[('EURUSD_otc',92,0,0,1001,900)])
        self.assertEqual({r[1:] for r in self.changes()[2:]},
                         {('EURUSD_otc',1001,92,0,0),('GBPUSD',1001,92,0,0)})
        self.n.handle('updateAssets',[],1002)
        self.assertEqual(self.snapshot(),[])
        self.assertEqual(len(self.changes()),4)

    def test_snapshot_and_event_history_rollback_together_on_write_failure(self):
        self.n.handle('updateAssets',[self.asset_row()],1000)
        saved=self.snapshot();events=self.changes()
        self.n.research.db.execute("CREATE TRIGGER reject_payout_event BEFORE INSERT ON asset_payout_events "
                                   "BEGIN SELECT RAISE(ABORT,'simulated write failure'); END")
        self.n.research.db.commit()
        with self.assertRaises(sqlite3.IntegrityError):
            self.n.handle('updateAssets',[self.asset_row(payout=80)],1001)
        self.assertEqual(self.snapshot(),saved)
        self.assertEqual(self.changes(),events)
        self.assertEqual(self.n.catalog['EURUSD_otc']['payout'],92)

    def test_reconnect_clears_old_catalogue_before_configuration_or_network_access(self):
        self.n.handle('updateAssets',[self.asset_row()],1000)
        self.n.latest={'EURUSD_otc':{'ts':1000,'price':1.1}}
        events=self.changes()
        with patch('signaldesk.night.time.time',return_value=1100), \
             patch('signaldesk.night.live.configuration',side_effect=live.AuthError()), \
             patch('signaldesk.night.websocket.create_connection') as connect:
            with self.assertRaises(live.AuthError):self.n.session()
        connect.assert_not_called()
        self.assertEqual(self.snapshot(),[])
        self.assertEqual(self.n.catalog,{})
        self.assertEqual(self.n.latest,{})
        self.assertEqual(self.n.connection_epoch,1100)
        self.assertEqual(self.changes(),events)


class NightProgressionTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)

    def session(self,folder=None,**kwargs):
        if kwargs.get('progressive'):kwargs.setdefault('base_stake',10)
        n=NightSession('unused',folder or self.tmp.name,10000,True,100,stake=20,**kwargs)
        self.addCleanup(n.research.db.close)
        self.ready(n)
        return n

    def ready(self,n):
        n.demo_verified=True;n.balance=10000;n.opened={};n.socket=Mock()
        n.catalog={'EURUSD_otc':{'available':True,'time60':True,'payout':92}}
        n.research.signal=Mock(return_value={'direction':'call'})

    def send_order(self,n,now):
        n.latest={'EURUSD_otc':{'ts':now,'price':1.1}}
        before=n.socket.send.call_count
        n.maybe_trade(now)
        self.assertEqual(n.socket.send.call_count,before+1)
        event,payload=json.loads(n.socket.send.call_args.args[0][2:])
        self.assertEqual(event,'openOrder')
        self.assertEqual((payload['isDemo'],payload['time']),(1,60))
        return payload

    def close_order(self,n,payload,profit):
        deal={'requestId':payload['requestId'],'id':f"broker-{payload['requestId']}",
              'asset':payload['asset'],'amount':payload['amount'],'openPrice':1.1}
        n.handle('successopenOrder',deal,1001)
        self.assertIn(deal['id'],n.opened)
        deal['profit']=profit
        n.handle_deal(deal,True)
        self.assertNotIn(deal['id'],n.opened)
        return deal

    def lose_to_step(self,n,step):
        for index,amount in enumerate(n.plan.status()['steps'][:step-1]):
            payload=self.send_order(n,1000+150*index)
            self.assertEqual(payload['amount'],amount)
            self.close_order(n,payload,-amount)

    def test_progressive_payload_requires_explicit_mode_and_demo(self):
        for steps in ((1,3,9,27),(10,30,90,270)):
            for amount in steps:
                with self.subTest(steps=steps,amount=amount):
                    payload=order_payload('EURUSD_otc','put',1,demo_verified=True,
                                          amount=amount,progressive=True,progression_stakes=steps)
                    self.assertEqual((payload['amount'],payload['isDemo'],payload['time']),(amount,1,60))
                    with self.assertRaises(ValueError):
                        order_payload('EURUSD_otc','put',1,demo_verified=False,
                                      amount=amount,progressive=True,progression_stakes=steps)
        for amount in (1,3,9,27):
            with self.subTest(default_profile_amount=amount):
                payload=order_payload('EURUSD_otc','put',1,demo_verified=True,
                                      amount=amount,progressive=True)
                self.assertEqual(payload['amount'],amount)
        for amount in (3,9,27,30,90,270):
            with self.subTest(fixed_rejected=amount),self.assertRaises(ValueError):
                order_payload('EURUSD_otc','call',1,demo_verified=True,amount=amount)
        for amount in (True,1.0,3.0,9.0,27.0,10.0,30.0,90.0,270.0,810):
            with self.subTest(invalid_progressive_amount=amount),self.assertRaises(ValueError):
                order_payload('EURUSD_otc','call',1,demo_verified=True,
                              amount=amount,progressive=True)

    def test_progressive_payload_accepts_only_two_explicit_profiles(self):
        for steps in ([1,3,9,27],[10,30,90,270]):
            with self.subTest(valid_profile=steps):
                payload=order_payload('EURUSD_otc','call',1,demo_verified=True,
                                      amount=steps[-1],progressive=True,progression_stakes=steps)
                self.assertEqual(payload['amount'],steps[-1])
        for steps in ((1,3,9,81),(1,3,9),(10,30,90,27),(True,3,9,27),(1.0,3,9,27)):
            with self.subTest(invalid_profile=steps),self.assertRaises(ValueError):
                order_payload('EURUSD_otc','call',1,demo_verified=True,
                              amount=1,progressive=True,progression_stakes=steps)
        for amount,steps in ((3,(10,30,90,270)),(30,(1,3,9,27))):
            with self.subTest(wrong_profile_amount=amount),self.assertRaises(ValueError):
                order_payload('EURUSD_otc','call',1,demo_verified=True,
                              amount=amount,progressive=True,progression_stakes=steps)

    def test_one_unit_profile_repeats_two_cycles_without_changing_run(self):
        n=self.session(progressive=True,base_stake=1)
        run_id=n.plan.status()['run_id'];steps=(1,3,9,27);last_max=None
        for index,amount in enumerate(steps*2):
            payload=self.send_order(n,1000+150*index)
            self.assertEqual(payload['amount'],amount)
            if index==4:
                before=n.plan.status()
                n.handle_deal(last_max,True)
                self.assertEqual(n.plan.status(),before)
            closed=self.close_order(n,payload,-amount)
            if index==3:last_max=closed
            status=n.plan.status()
            self.assertEqual((n.stake,status['step']),(steps[(index+1)%4],(index+1)%4+1))
            self.assertEqual((status['base_stake'],status['steps'],status['after_max_loss']),
                             (1,list(steps),'reset_to_1'))
            self.assertEqual(status['run_id'],run_id)
            self.assertFalse(status['blocked'])
        self.assertEqual(n.socket.send.call_count,8)
        restored=self.session()
        self.assertEqual(restored.plan.status(),n.plan.status())
        self.assertEqual(self.send_order(restored,2200)['amount'],1)

    def test_one_unit_profile_win_resets_and_tie_keeps_each_step(self):
        for step,amount in enumerate((1,3,9,27),1):
            for profit in (0,.01):
                with self.subTest(step=step,profit=profit):
                    folder=Path(self.tmp.name)/f'{step}-{profit}'
                    n=self.session(folder,progressive=True,base_stake=1)
                    self.lose_to_step(n,step)
                    payload=self.send_order(n,1000+150*(step-1))
                    self.assertEqual(payload['amount'],amount)
                    self.close_order(n,payload,profit)
                    expected=amount if profit==0 else 1
                    self.assertEqual(n.stake,expected)
                    self.assertEqual(n.plan.status()['step'],step if profit==0 else 1)
                    self.assertEqual(self.send_order(n,1000+150*step)['amount'],expected)

    def test_explicit_base_change_resets_once_and_preserves_closed_ledger(self):
        previous=self.session(progressive=True)
        payload=self.send_order(previous,1000)
        self.close_order(previous,payload,-10)
        before=previous.plan.status()
        ledger=previous.research.db.execute('SELECT * FROM demo_orders').fetchall()
        changed=self.session(progressive=True,base_stake=1)
        self.assertEqual((changed.stake,changed.plan.status()['base_stake'],changed.plan.status()['step']),(1,1,1))
        self.assertEqual(changed.plan.status()['run_id'],before['run_id']+1)
        self.assertEqual(changed.research.db.execute('SELECT * FROM demo_orders').fetchall(),ledger)
        payload=self.send_order(changed,1150)
        self.close_order(changed,payload,-1)
        same=self.session(progressive=True,base_stake=1)
        self.assertEqual(same.plan.status(),changed.plan.status())
        self.assertEqual(self.send_order(same,1300)['amount'],3)

    def test_base_change_rejects_unresolved_order_and_keeps_legacy_profile(self):
        for status in ('INTENT','OPEN','UNKNOWN'):
            with self.subTest(status=status):
                folder=Path(self.tmp.name)/status
                previous=self.session(folder,progressive=True)
                payload=self.send_order(previous,1000)
                if status=='OPEN':
                    previous.handle('successopenOrder',{'requestId':payload['requestId'],'id':'pending',
                        'asset':payload['asset'],'amount':10},1001)
                elif status=='UNKNOWN':previous.maybe_trade(1200)
                before=previous.plan.status()
                ledger=previous.research.db.execute('SELECT * FROM demo_orders').fetchall()
                with self.assertRaises(ValueError):self.session(folder,progressive=True,base_stake=1)
                self.assertEqual(previous.plan.status(),before)
                self.assertEqual(previous.research.db.execute('SELECT * FROM demo_orders').fetchall(),ledger)
                same=self.session(folder,progressive=True,base_stake=10)
                self.assertEqual(same.plan.status(),before)

    def test_loss_advances_next_payload_with_committed_order_binding(self):
        n=self.session(progressive=True)
        self.assertEqual((n.fixed_stake,n.stake),(20,10))
        with self.assertRaises(AttributeError):n.stake=270
        def inspect_send(frame):
            _,payload=json.loads(frame[2:])
            with closing(sqlite3.connect(Path(self.tmp.name)/'analysis.sqlite3')) as observer:
                row=observer.execute('SELECT amount,status FROM demo_orders WHERE request_id=?',
                                     (payload['requestId'],)).fetchone()
                self.assertEqual(row,(payload['amount'],'INTENT'))
                restored=ProgressionPlan(observer)
                self.assertEqual(restored.next_stake(1),payload['amount'])
                another=1 if payload['requestId']!=1 else 2
                with self.assertRaises(ValueError):restored.register_order(another,payload['amount'])
                observer.rollback()
        n.socket.send.side_effect=inspect_send
        first=self.send_order(n,1000)
        self.assertEqual(first['amount'],10)
        self.close_order(n,first,-10)
        self.assertEqual((n.stake,n.plan.status()['step']),(30,2))
        second=self.send_order(n,1150)
        self.assertEqual(second['amount'],30)

    def test_win_at_each_step_resets_next_order_to_ten(self):
        for step,amount in enumerate((10,30,90,270),1):
            with self.subTest(step=step):
                n=self.session(Path(self.tmp.name)/str(step),progressive=True)
                self.lose_to_step(n,step)
                payload=self.send_order(n,1000+150*(step-1))
                self.assertEqual(payload['amount'],amount)
                self.close_order(n,payload,.01)
                self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
                self.assertEqual(self.send_order(n,1000+150*step)['amount'],10)

    def test_zero_profit_keeps_step_and_duplicate_close_does_not_advance(self):
        n=self.session(progressive=True)
        first=self.send_order(n,1000)
        closed=self.close_order(n,first,-10)
        n.handle_deal(closed,True)
        self.assertEqual((n.stake,n.plan.status()['step']),(30,2))
        second=self.send_order(n,1150)
        n.handle_deal(closed,True)
        self.assertEqual(n.stake,30)
        self.close_order(n,second,0)
        self.assertEqual((n.stake,n.plan.status()['step']),(30,2))
        self.assertEqual(self.send_order(n,1300)['amount'],30)

    def test_eight_losses_repeat_two_cycles_and_old_max_close_is_idempotent(self):
        n=self.session(progressive=True)
        run_id=n.plan.status()['run_id']
        steps=(10,30,90,270)
        max_close=None
        for index,amount in enumerate(steps*2):
            payload=self.send_order(n,1000+150*index)
            self.assertEqual(payload['amount'],amount)
            if index==4:
                n.handle_deal(max_close,True)
                self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
                self.assertEqual(n.research.db.execute('SELECT status FROM demo_orders WHERE request_id=?',
                    (payload['requestId'],)).fetchone(),('INTENT',))
            closed=self.close_order(n,payload,-amount)
            if index==3:max_close=closed
            if index==4:n.handle_deal(max_close,True)
            status=n.plan.status()
            self.assertEqual((n.stake,status['step']),(steps[(index+1)%4],(index+1)%4+1))
            self.assertFalse(status['blocked'])
            self.assertIsNone(status['blocked_reason'])
            self.assertEqual(status['after_max_loss'],'reset_to_10')
            self.assertEqual(status['run_id'],run_id)
        self.assertEqual(n.socket.send.call_count,8)
        self.assertEqual((n.stake,n.plan.status()['step']),(10,1))

    def test_reopening_session_preserves_step_before_and_after_cycle_reset(self):
        steps=(10,30,90,270)
        for losses in range(6):
            with self.subTest(losses=losses):
                folder=Path(self.tmp.name)/str(losses)
                previous=self.session(folder,progressive=True)
                for index in range(losses):
                    payload=self.send_order(previous,1000+150*index)
                    self.close_order(previous,payload,-payload['amount'])
                before=previous.plan.status()
                restored=self.session(folder)
                self.assertEqual(restored.plan.status(),before)
                self.assertFalse(restored.plan.status()['blocked'])
                self.assertEqual(self.send_order(restored,1000+150*losses)['amount'],steps[losses%4])

    def test_new_session_migrates_legacy_max_loss_block_without_restart(self):
        previous=self.session(progressive=True)
        run_id=previous.plan.status()['run_id']
        previous.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,profit) "
            "VALUES(1,'EURUSD_otc','call',270,800,60,'CLOSED',-270)")
        previous.research.db.execute("UPDATE staking_state SET step=3,blocked=1,reason='LOSS_AT_MAX_STAKE' WHERE id=1")
        previous.research.db.commit()
        ledger=previous.research.db.execute('SELECT * FROM demo_orders').fetchall()
        restored=self.session()
        self.assertEqual((restored.stake,restored.plan.status()['step']),(10,1))
        self.assertFalse(restored.plan.status()['blocked'])
        self.assertEqual(restored.plan.status()['run_id'],run_id)
        self.assertEqual(restored.research.db.execute('SELECT * FROM demo_orders').fetchall(),ledger)
        self.assertEqual(self.send_order(restored,1000)['amount'],10)

    def test_legacy_fixed_order_does_not_advance_progression(self):
        n=self.session(progressive=True)
        n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status) "
            "VALUES(1,'EURUSD_otc','call',20,800,60,'INTENT')")
        n.research.db.commit()
        self.close_order(n,{'requestId':1,'asset':'EURUSD_otc','amount':20},-20)
        self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
        self.assertEqual(self.send_order(n,1000)['amount'],10)

    def test_reopening_session_preserves_order_cooldown(self):
        previous=self.session()
        previous.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,profit) "
            "VALUES(1,'EURUSD_otc','call',20,1000,60,'CLOSED',-20)")
        previous.research.db.commit()
        restored=self.session()
        restored.latest={'EURUSD_otc':{'ts':1100,'price':1.1}}
        restored.maybe_trade(1100)
        restored.socket.send.assert_not_called()
        self.assertEqual(self.send_order(restored,1120)['amount'],20)

    def test_register_failure_rolls_back_both_order_and_plan_before_send(self):
        n=self.session(progressive=True)
        register=n.plan.register_order
        def fail_after_register(*args):
            register(*args)
            raise sqlite3.OperationalError('simulated registration failure')
        n.latest={'EURUSD_otc':{'ts':1000,'price':1.1}}
        with patch.object(n.plan,'register_order',side_effect=fail_after_register):
            with self.assertRaises(sqlite3.OperationalError):n.maybe_trade(1000)
        n.socket.send.assert_not_called()
        self.assertEqual(n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],0)
        self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
        self.assertEqual(self.send_order(n,1150)['amount'],10)

    def test_settlement_failure_rolls_back_ledger_and_step_together(self):
        n=self.session(progressive=True)
        payload=self.send_order(n,1000)
        deal={'requestId':payload['requestId'],'id':'atomic-close','asset':payload['asset'],
              'amount':10,'profit':-10}
        n.handle('successopenOrder',deal,1001)
        settle=n.plan.settle_order
        def fail_after_settle(*args):
            settle(*args)
            raise sqlite3.OperationalError('simulated settlement failure')
        with patch.object(n.plan,'settle_order',side_effect=fail_after_settle):
            with self.assertRaises(sqlite3.OperationalError):n.handle_deal(deal,True)
        self.assertEqual(n.research.db.execute('SELECT status,profit FROM demo_orders').fetchone(),('OPEN',None))
        self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
        self.assertIn('atomic-close',n.opened)
        n.handle_deal(deal,True)
        self.assertEqual(n.research.db.execute('SELECT status,profit FROM demo_orders').fetchone(),('CLOSED',-10))
        self.assertEqual((n.stake,n.plan.status()['step']),(30,2))

    def test_only_matching_rejection_can_release_progression_binding(self):
        for request in ('missing','bool','string','wrong'):
            with self.subTest(request=request):
                n=self.session(Path(self.tmp.name)/request,progressive=True)
                payload=self.send_order(n,1000)
                rid=payload['requestId']
                rejection={'error':'BROKER_REJECTED'}
                another=1 if rid!=1 else 2
                if request!='missing':
                    rejection['requestId']={'bool':True,'string':str(rid),'wrong':another}[request]
                n.handle('failopenOrder',rejection,1001)
                self.assertEqual(n.research.db.execute('SELECT status FROM demo_orders').fetchone(),('INTENT',))
                self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
                self.assertEqual(n.trading_halted,request!='wrong')
                with self.assertRaises(ValueError):n.plan.register_order(another,10)
                n.handle('failopenOrder',{'requestId':rid,'error':'BROKER_REJECTED'},1002)
                self.assertEqual(n.research.db.execute('SELECT status FROM demo_orders').fetchone(),('REJECTED',))
                self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
                n.trading_halted=False
                self.assertEqual(self.send_order(n,1150)['amount'],10)

    def test_cancel_failure_rolls_back_rejection_and_binding(self):
        n=self.session(progressive=True)
        payload=self.send_order(n,1000)
        rejection={'requestId':payload['requestId'],'error':'BROKER_REJECTED'}
        cancel=n.plan.cancel_order
        def fail_after_cancel(*args):
            cancel(*args)
            raise sqlite3.OperationalError('simulated cancellation failure')
        with patch.object(n.plan,'cancel_order',side_effect=fail_after_cancel):
            with self.assertRaises(sqlite3.OperationalError):n.handle('failopenOrder',rejection,1001)
        self.assertEqual(n.research.db.execute('SELECT status FROM demo_orders').fetchone(),('INTENT',))
        self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
        another=1 if payload['requestId']!=1 else 2
        with self.assertRaises(ValueError):n.plan.register_order(another,10)
        n.handle('failopenOrder',rejection,1002)
        self.assertEqual(n.research.db.execute('SELECT status FROM demo_orders').fetchone(),('REJECTED',))
        n.trading_halted=False
        self.assertEqual(self.send_order(n,1150)['amount'],10)

    def test_conflicting_ack_identifiers_preserve_ledger_and_progression(self):
        for conflict in ('two_rows','changed_broker','wrong_request','bool_request'):
            with self.subTest(conflict=conflict):
                n=self.session(Path(self.tmp.name)/conflict,progressive=True)
                payload=self.send_order(n,1000)
                rid=payload['requestId'];another=1 if rid!=1 else 2
                deal={'requestId':rid,'id':'assigned-broker','asset':payload['asset'],'amount':10}
                n.handle('successopenOrder',deal,1001)
                deal=dict(deal,profit=-10)
                if conflict=='two_rows':
                    n.research.db.execute("INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,broker_id) "
                        "VALUES(?,'EURUSD_otc','call',10,800,60,'OPEN','legacy-broker')",(another,))
                    n.research.db.commit()
                    deal['id']='legacy-broker'
                elif conflict=='changed_broker':
                    deal['id']='replacement-broker'
                else:
                    deal['requestId']=another if conflict=='wrong_request' else True
                before=n.research.db.execute('SELECT request_id,status,profit,broker_id FROM demo_orders ORDER BY request_id').fetchall()
                plan_before=n.plan.status()
                n.handle_deal(deal,True)
                self.assertTrue(n.trading_halted)
                self.assertEqual(n.research.db.execute('SELECT request_id,status,profit,broker_id FROM demo_orders ORDER BY request_id').fetchall(),before)
                self.assertEqual(n.plan.status(),plan_before)
                self.assertEqual(n.research.db.execute("SELECT COUNT(*) FROM events WHERE code='DEMO_ACK_ID_MISMATCH'").fetchone()[0],1)

    def test_unknown_outcome_neither_advances_nor_retries_after_reopen(self):
        n=self.session(progressive=True)
        n.socket.send.side_effect=OSError('simulated send failure')
        n.latest={'EURUSD_otc':{'ts':1000,'price':1.1}}
        with self.assertRaises(OSError):n.maybe_trade(1000)
        n.maybe_trade(1200)
        n.socket.send.assert_called_once()
        self.assertEqual((n.stake,n.plan.status()['step']),(10,1))
        self.assertEqual(n.research.db.execute('SELECT amount,status FROM demo_orders').fetchone(),(10,'UNKNOWN'))
        restored=self.session()
        self.assertEqual(restored.stake,10)
        restored.latest={'EURUSD_otc':{'ts':1300,'price':1.1}}
        restored.maybe_trade(1300)
        restored.socket.send.assert_not_called()
        self.assertEqual(restored.plan.status()['run_id'],n.plan.status()['run_id'])

    def test_max_step_requires_full_balance_of_270(self):
        n=self.session(progressive=True)
        self.lose_to_step(n,4)
        self.assertEqual(n.stake,270)
        n.latest={'EURUSD_otc':{'ts':1450,'price':1.1}}
        for balance in (10,90,269.99):
            with self.subTest(balance=balance):
                n.balance=balance;n.maybe_trade(1450)
                self.assertEqual(n.socket.send.call_count,3)
                self.assertEqual(n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],3)
        n.balance=270
        self.assertEqual(self.send_order(n,1450)['amount'],270)


class NightConfirmedDeliveryTests(unittest.TestCase):
    """The live CLI executes eligible confirmed forecasts, never a second SMA decision."""
    def setUp(self):
        import hashlib
        from signaldesk.model_validation import MODEL,MODEL_VERSION
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.now=1000.2
        with patch('signaldesk.night.time.time',return_value=1000):
            self.n=NightSession('unused',self.tmp.name,3000,True,25,progressive=True,base_stake=1,
                min_payout=92,require_receipts=True,receipt_path=Path(self.tmp.name)/'receipts.sqlite3')
        self.addCleanup(self.n.research.db.close)
        self.n.demo_verified=True;self.n.balance=50000;self.n.opened={};self.n.socket=Mock()
        asset='AUDCAD_otc'  # Outside the old six-pair trading POOL.
        self.n.catalog={asset:dict(available=True,time60=True,payout=92)}
        self.n.latest={asset:dict(ts=self.now,price=1.1,kind='stream')}
        cur=self.n.research.db.execute('''INSERT INTO predictions
            (asset,model,model_version,created,due,entry_ts,entry,direction)
            VALUES (?,?,?,1000,1060,1000,1.1,'call')''',(asset,MODEL,MODEL_VERSION))
        self.n.research.db.commit()
        decision=dict(eligible=True,reason_codes=[],quality={'eligible':True},
                      validation={'eligible':True},rule_version=MODEL_VERSION)
        self.receipt=dict(source_key=hashlib.sha256(str((Path(self.tmp.name)/'analysis.sqlite3').resolve()).encode()).hexdigest(),
            prediction_id=cur.lastrowid,asset=asset,direction='call',created=1000,due=1060,entry_ts=1000,
            payout=92,telegram_message_id=42,delivery_batch='confirmed-batch',sent_at=1000.1,
            decision=decision,model=MODEL,model_version=MODEL_VERSION)
        self.n.receipts=Mock();self.n.receipts.candidates.return_value=[self.receipt]
        quality=patch('signaldesk.decision_quality.assess_market',return_value={'eligible':True,'reason_codes':[]})
        self.quality=quality.start();self.addCleanup(quality.stop)

    def tick(self,now=None):
        with patch('signaldesk.night.time.time',return_value=self.now if now is None else now):
            self.n.maybe_trade(self.now if now is None else now)

    def reasons(self):
        return [reason for (packed,) in self.n.research.db.execute('SELECT reason_codes FROM execution_checks')
                for reason in json.loads(packed)]

    def test_selected_pair_outside_pool_has_durable_receipt_and_decision_before_send(self):
        def inspect(frame):
            event,payload=json.loads(frame[2:])
            self.assertEqual((event,payload['asset'],payload['direction'] if 'direction' in payload else payload['action']),
                             ('openOrder',self.receipt['asset'],'call'))
            self.assertEqual((payload['amount'],payload['isDemo']),(1,1))
            with closing(sqlite3.connect(Path(self.tmp.name)/'analysis.sqlite3')) as reader:
                saved=reader.execute('''SELECT prediction_id,message_id,delivery_batch,source_kind,
                    intent_at,order_sent_at,decision_json,runtime_run_id FROM demo_orders''').fetchone()
                self.assertEqual(saved[:4],(self.receipt['prediction_id'],42,'confirmed-batch','stream'))
                self.assertEqual(saved[4:6],(self.now,self.now))
                self.assertEqual(json.loads(saved[6]),self.receipt['decision'])
                self.assertEqual(saved[7],self.n.runtime_id)
        self.n.socket.send.side_effect=inspect
        self.tick()
        self.n.socket.send.assert_called_once()

    def test_no_receipt_never_falls_back_to_local_sma(self):
        self.n.receipts.candidates.return_value=[]
        self.n.research.signal=Mock(return_value={'direction':'call'})
        self.tick()
        self.n.socket.send.assert_not_called();self.n.research.signal.assert_not_called()
        self.assertIn('NO_CONFIRMED_ELIGIBLE_SIGNAL',self.reasons())

    def test_source_identity_direction_version_and_stock_mismatches_do_not_trade(self):
        import copy
        cases=[dict(source_key='another-source'),dict(direction='put'),dict(model_version='legacy'),
               dict(asset='AAPL'),dict(telegram_message_id=None),dict(sent_at=1001)]
        for changes in cases:
            with self.subTest(changes=changes):
                receipt=copy.deepcopy(self.receipt);receipt.update(changes)
                self.n.receipts.candidates.return_value=[receipt]
                self.tick()
        self.n.socket.send.assert_not_called()
        self.assertEqual(self.n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],0)

    def test_ineligible_or_unvalidated_snapshot_is_not_executable(self):
        import copy
        for component in ('eligible','quality','validation'):
            receipt=copy.deepcopy(self.receipt)
            if component=='eligible':receipt['decision']['eligible']=False
            else:receipt['decision'][component]['eligible']=False
            self.n.receipts.candidates.return_value=[receipt]
            with self.subTest(component=component):self.tick()
        self.n.socket.send.assert_not_called()
        self.assertIn('RECEIPT_NOT_ELIGIBLE',self.reasons())

    def test_stale_delivery_current_quote_and_failed_quality_are_not_executed(self):
        self.tick(now=1006)
        self.n.latest[self.receipt['asset']]['kind']='history'
        self.tick()
        self.n.latest[self.receipt['asset']]['kind']='stream'
        self.quality.return_value={'eligible':False,'reason_codes':['MISSING_STREAM_MINUTES']}
        self.tick()
        self.n.socket.send.assert_not_called()
        self.assertIn('RECEIPT_STALE',self.reasons())
        self.assertIn('EXECUTION_QUOTE_STALE',self.reasons())
        self.assertIn('EXECUTION_QUALITY_FAILED',self.reasons())

    def test_current_payout_drop_rejects_even_confirmed_receipt(self):
        self.n.catalog[self.receipt['asset']]['payout']=91
        self.tick()
        self.n.socket.send.assert_not_called()
        self.assertIn('PAYOUT_OR_MARKET_UNAVAILABLE',self.reasons())

    def test_unknown_send_retains_intent_and_is_never_replayed(self):
        self.n.socket.send.side_effect=OSError('fake socket interruption')
        with self.assertRaises(OSError):self.tick()
        self.assertEqual(self.n.research.db.execute('SELECT status FROM demo_orders').fetchone()[0],'INTENT')
        self.tick(now=1101)
        self.n.socket.send.assert_called_once()
        self.assertEqual(self.n.research.db.execute('SELECT status FROM demo_orders').fetchone()[0],'UNKNOWN')

    def test_rejected_prediction_receipt_is_also_never_replayed(self):
        self.tick()
        rid=self.n.research.db.execute('SELECT request_id FROM demo_orders').fetchone()[0]
        with self.n.research.db:
            self.n.research.db.execute("UPDATE demo_orders SET status='REJECTED' WHERE request_id=?",(rid,))
            self.n.plan.cancel_order(rid)
        self.n.last_order=0
        self.tick(now=1000.3)
        self.n.socket.send.assert_called_once()
        self.assertIn('PREDICTION_ALREADY_ATTEMPTED',self.reasons())

    def test_intent_delay_beyond_five_seconds_rejects_without_socket_send(self):
        with patch('signaldesk.night.time.time',side_effect=[1000.2,1006]):
            self.n.maybe_trade(self.now)
        self.n.socket.send.assert_not_called()
        self.assertEqual(self.n.research.db.execute('SELECT status,reason FROM demo_orders').fetchone(),
                         ('REJECTED','RECEIPT_STALE'))
        self.assertEqual(self.n.plan.status()['next_stake'],1)

    def test_broker_ack_records_latency_once_without_mutating_signal(self):
        self.tick()
        rid=self.n.research.db.execute('SELECT request_id FROM demo_orders').fetchone()[0]
        deal={'requestId':rid,'id':'broker-demo','asset':self.receipt['asset'],'amount':1,'openPrice':1.1,'isDemo':1}
        with patch('signaldesk.night.time.time',return_value=1000.7):self.n.handle_deal(deal)
        with patch('signaldesk.night.time.time',return_value=1001):self.n.handle_deal(deal)
        saved=self.n.research.db.execute('SELECT signal_created,sent_at,intent_at,ack_at,entry_delay FROM demo_orders').fetchone()
        self.assertEqual(saved[:4],(1000,1000.1,1000.2,1000.7))
        self.assertAlmostEqual(saved[4],0.7)

    def test_cash_stop_prevents_new_intent_and_diagnoses_no_trade(self):
        with self.n.research.db:
            self.n.research.db.execute('''INSERT INTO demo_orders
                (request_id,asset,direction,amount,created,horizon,status,profit,closed)
                VALUES (123,'EURUSD','call',40,800,60,'CLOSED',-40,900)''')
        self.tick()
        self.n.socket.send.assert_not_called()
        self.assertIn('DAILY_LOSS_LIMIT',self.reasons())
        self.assertEqual(self.n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],1)

    def test_forecast_due_and_expected_order_expiry_are_distinct_and_journaled(self):
        self.tick()
        row=self.n.research.db.execute('SELECT forecast_due,expected_order_due,expiry_offset_seconds FROM demo_orders').fetchone()
        self.assertEqual(row[:2],(1060,1060.2))
        self.assertAlmostEqual(row[2],0.2)
        self.assertEqual(self.n.max_entry_delay,3)

    def test_expiry_milliseconds_are_not_silently_converted(self):
        self.tick()
        rid=self.n.research.db.execute('SELECT request_id FROM demo_orders').fetchone()[0]
        deal={'requestId':rid,'id':'broker-demo','asset':self.receipt['asset'],'amount':1,'closeTime':1060200}
        with patch('signaldesk.night.time.time',return_value=1000.7):self.n.handle_deal(deal)
        self.assertIsNone(self.n.research.db.execute('SELECT broker_due FROM demo_orders').fetchone()[0])
        deal['closeTime']=1060.2
        with patch('signaldesk.night.time.time',return_value=1000.8):self.n.handle_deal(deal)
        self.assertEqual(self.n.research.db.execute('SELECT broker_due FROM demo_orders').fetchone()[0],1060.2)


class NightExternalExecutionTests(unittest.TestCase):
    """A separate account executor consumes a collector read-only; all sends are mocked."""
    def setUp(self):
        import hashlib
        from signaldesk.model_validation import MODEL,MODEL_VERSION,register_protocol
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.source=Research(self.root/'canonical');self.addCleanup(self.source.db.close)
        register_protocol(self.source.db,900)
        self.now=1000.2;self.asset='AUDCAD_otc'
        row=self.source.db.execute('''INSERT INTO predictions
            (asset,model,model_version,created,due,entry_ts,entry,direction)
            VALUES (?,?,?,1000,1060,1000,1.1,'call')''',(self.asset,MODEL,MODEL_VERSION))
        self.source.db.execute('INSERT INTO market_assets VALUES (?,92,1,1,999,900)',(self.asset,))
        self.source.db.execute('INSERT INTO market_assets VALUES (?,92,1,1,999,900)',('GBPJPY_otc',))
        self.source.db.executemany("INSERT INTO quotes VALUES (?, ?,1.1,'stream',?,?)",
            [(self.asset,stamp,stamp,stamp) for stamp in (1000,self.now)])
        self.source.db.commit()
        self.path=self.source.folder/'analysis.sqlite3'
        self.n=NightSession('unused',self.root/'execution',3000,True,25,progressive=True,base_stake=1,
            min_payout=92,require_receipts=True,execution_source=self.path,
            receipt_path=self.root/'receipts.sqlite3')
        self.addCleanup(self.n.research.db.close);self.addCleanup(self.n.signal_source_db.close)
        self.n.demo_verified=True;self.n.balance=50000;self.n.opened={};self.n.socket=Mock()
        decision=dict(eligible=True,quality={'eligible':True},validation={'eligible':True},rule_version=MODEL_VERSION)
        self.receipt=dict(source_key=hashlib.sha256(str(self.path.resolve()).encode()).hexdigest(),
            prediction_id=row.lastrowid,asset=self.asset,direction='call',created=1000,due=1060,entry_ts=1000,
            payout=92,telegram_message_id=42,delivery_batch='external-confirmed',sent_at=1000.1,
            decision=decision,model=MODEL,model_version=MODEL_VERSION)
        self.n.receipts=Mock();self.n.receipts.candidates.return_value=[self.receipt]
        quality=patch('signaldesk.decision_quality.assess_market',return_value={'eligible':True})
        self.quality=quality.start();self.addCleanup(quality.stop)

    def dump(self):
        return '\n'.join(self.source.db.iterdump())

    def tick(self):
        with patch('signaldesk.night.time.time',return_value=self.now):self.n.maybe_trade(self.now)

    def reasons(self):
        return [code for (packed,) in self.n.research.db.execute('SELECT reason_codes FROM execution_checks')
                for code in json.loads(packed)]

    def test_confirmed_canonical_signal_creates_only_own_mock_intent_and_no_source_mutation(self):
        before=self.dump()
        self.assertFalse(self.n.quotes_enabled)
        self.assertEqual(self.n.signal_source_db.execute('PRAGMA query_only').fetchone()[0],1)
        self.tick()
        self.n.socket.send.assert_called_once()
        self.assertEqual(self.n.receipts.candidates.call_args.args[0],self.path.resolve())
        self.assertIs(self.quality.call_args.args[0],self.n.signal_source_db)
        self.assertEqual(set(self.n.latest),{self.asset})
        self.assertEqual(self.n.research.db.execute('SELECT asset,prediction_id,status FROM demo_orders').fetchone(),
                         (self.asset,self.receipt['prediction_id'],'INTENT'))
        self.assertEqual(self.n.research.db.execute('SELECT COUNT(*) FROM predictions').fetchone()[0],0)
        self.assertEqual(self.source.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],0)
        self.assertEqual(self.dump(),before)
        with self.assertRaises(sqlite3.OperationalError):
            self.n.signal_source_db.execute('DELETE FROM quotes')
        self.n.checkpoint()
        status=json.loads((self.n.research.folder/'status.json').read_text())
        self.assertEqual(status['external_source'],str(self.path.resolve()))
        self.assertIs(status['quotes_enabled'],False)
        self.assertIs(status['opened_deals_known'],True)
        self.assertEqual(status['opened_deals_count'],0)
        self.n.opened=None
        self.n.checkpoint()
        status=json.loads((self.n.research.folder/'status.json').read_text())
        self.assertIs(status['opened_deals_known'],False)
        self.assertIsNone(status['opened_deals_count'])

    def test_canonical_prediction_binding_is_required_even_when_own_ledger_has_matching_row(self):
        self.source.db.execute('UPDATE predictions SET direction=\'put\'');self.source.db.commit()
        self.tick()
        self.n.socket.send.assert_not_called()
        self.assertIn('RECEIPT_PREDICTION_MISMATCH',self.reasons())

    def test_external_stream_requires_timely_received_time_and_current_source_epoch(self):
        cases=[(1000.2,1000.3,900),(1000.2,999,900),(996,996,900),(1000.2,1000.2,1001)]
        for stamp,received,epoch in cases:
            with self.subTest(stamp=stamp,received=received,epoch=epoch):
                with self.source.db:
                    self.source.db.execute('DELETE FROM quotes')
                    self.source.db.execute("INSERT INTO quotes VALUES (?,?,1.1,'stream',?,?)",(self.asset,stamp,received,stamp))
                    self.source.db.execute('UPDATE market_assets SET connection_epoch=? WHERE asset=?',(epoch,self.asset))
                self.tick()
        self.n.socket.send.assert_not_called()
        self.assertEqual(self.n.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0],0)

    def test_no_confirmation_and_observed_broker_payout_drop_do_not_trade(self):
        self.n.receipts.candidates.return_value=[]
        self.tick()
        self.n.receipts.candidates.return_value=[self.receipt]
        self.n.account_catalog={self.asset:dict(payout=91,available=True,time60=True)}
        self.tick()
        self.n.socket.send.assert_not_called()
        self.assertIn('NO_CONFIRMED_ELIGIBLE_SIGNAL',self.reasons())
        self.assertIn('PAYOUT_OR_MARKET_UNAVAILABLE',self.reasons())

    def test_execution_socket_authenticates_account_without_subscriptions_history_or_prediction(self):
        before=self.dump()
        sock=Mock()
        public=NightMarketCatalogueTests.asset_row(self.asset)
        frames=iter(['0{}','40{}','42["successauth",{}]',
            '42["successupdateBalance",{"isDemo":1,"balance":50000}]','42["updateOpenedDeals",[]]',
            '42'+json.dumps(['updateAssets',[public]]),'42["updateStream",[["ignored",1,1]]]', '2',''])
        clock=[0.0]
        def recv():
            clock[0]+=1
            return next(frames)
        sock.recv.side_effect=recv
        config=SimpleNamespace(url='wss://demo-api-eu.po.market/socket.io/',origin='https://pocketoption.com',
                               user_agent='test',auth='42["auth",{"isDemo":1}]')
        self.n.maybe_trade=Mock()
        self.n.research.predict=Mock();self.n.research.evaluate=Mock();self.n.research.add=Mock()
        self.n._last_checkpoint=self.now
        with patch('signaldesk.night.live.configuration',return_value=config), \
             patch('signaldesk.night.websocket.create_connection',return_value=sock), \
             patch('signaldesk.night.live.quotes_from_event',side_effect=AssertionError('execution must not parse quote feed')), \
             patch('signaldesk.night.time.time',return_value=self.now), \
             patch('signaldesk.night.time.monotonic',side_effect=lambda:clock[0]):
            with self.assertRaises(SocketEofError):self.n.session()
        sent=[call.args[0] for call in sock.send.call_args_list]
        self.assertIn(config.auth,sent);self.assertIn('3',sent)
        self.assertFalse(any('subscribeSymbol' in frame or 'changeSymbol' in frame or 'openOrder' in frame for frame in sent))
        self.n.research.predict.assert_not_called();self.n.research.evaluate.assert_not_called();self.n.research.add.assert_not_called()
        self.assertTrue(self.n.demo_verified);self.assertEqual(self.n.opened,{})
        self.assertGreater(self.n.maybe_trade.call_count,0)
        self.assertEqual(self.dump(),before)

    def test_external_mode_rejects_missing_source_or_unconfirmed_execution_mode(self):
        for kwargs in ({'allow_demo_orders':False,'require_receipts':True},
                       {'allow_demo_orders':True,'require_receipts':False}):
            with self.subTest(kwargs=kwargs),self.assertRaises(ValueError):
                NightSession('unused',self.root/'bad-mode',3000,execution_source=self.path,**kwargs)
        absent=self.root/'absent-source'/'analysis.sqlite3'
        with self.assertRaises(sqlite3.OperationalError):
            NightSession('unused',self.root/'bad-source',3000,True,require_receipts=True,execution_source=absent)
        self.assertFalse(absent.exists())

    def test_cli_account_execution_lock_prevents_parallel_executor(self):
        shared=self.root/'account';lock=Mock();lock.acquire.return_value=False
        argv=['night','--har','unused','--folder',str(self.root/'execution-cli'),'--deadline','3000',
              '--execution-source',str(self.path),'--allow-demo-orders']
        with patch('sys.argv',argv),patch('signaldesk.night.time.time',return_value=1000), \
             patch('signaldesk.telegram_notify.data_folder',return_value=shared), \
             patch('signaldesk.night.InstanceLock',return_value=lock) as make_lock, \
             patch('signaldesk.night.NightSession') as constructor,redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as stopped:main()
        self.assertEqual(stopped.exception.code,1)
        constructor.assert_not_called()
        self.assertEqual(make_lock.call_args.args[0],shared/'demo_execution.lock')

    def test_cli_external_source_requires_explicit_demo_authorization(self):
        argv=['night','--har','unused','--folder',str(self.root/'execution-cli'),'--deadline','3000',
              '--execution-source',str(self.path)]
        with patch('sys.argv',argv),patch('signaldesk.night.NightSession') as constructor,redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):main()
        constructor.assert_not_called()


if __name__=='__main__':unittest.main()
