from unittest.mock import patch
from tests import test_multi_pair_notifications as f
from signaldesk import candle2_observations as c

class Candle2DispatchTests(f.MultiPairNotificationTests):
 def test_new_path_owner_message_not_forecast_and_no_duplicate(self):
  self.now=self.start()+25
  self.live_spike('AUDUSD')
  self.notifier.require_validation=True
  (self.store.folder/'candle2_observations.enabled').touch()
  spike=dict(minute=int(self.now//120)*120,forming=True,candle2=True,direction='up',
    marker=chr(0x1f7e2),range=.01,ratio=3.1,price=1.03,level=1.02,breakout_pct=.98,baseline_n=50,end=int(self.now//120)*120+120)
  with patch.object(c,'detect',side_effect=lambda db,asset,now: spike if asset=='AUDUSD' else None):
   self.assertEqual(self.notifier.poll(self.path),0)  # Fixture catalogue begins stale.
   with self.writer:
    self.writer.execute("update market_assets set updated=?,payout=91 where asset='AUDUSD'",(self.now,))
   self.assertEqual(self.notifier.poll(self.path),0)
   with self.writer:
    self.writer.execute("update market_assets set payout=95 where asset='AUDUSD'")
   self.assertEqual(self.notifier.poll(self.path),1)
   self.assertEqual(self.signal_client.call.call_count,1)
   call=self.signal_client.call.call_args
   self.assertEqual(call.args[1]['chat_id'],123)
   self.assertIn('95%',call.args[1]['text'])
   self.assertIn('1.02',call.args[1]['text'])
   self.assertIn(chr(0x1f7e2),call.args[1]['text'])
   rows=self.store.db.execute("select ids,status from deliveries where batch like 'urgent:%'").fetchall()
   self.assertEqual(rows,[('[]','SENT')])
   self.assertEqual(self.store.db.execute("select count(*) from pair_forecast_minutes").fetchone()[0],0)
   self.notifier.poll(self.path)
   self.assertEqual(self.signal_client.call.call_count,1)
