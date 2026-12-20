"""The primary loop must service independently due candle jobs between cycles."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import candle_learning, learning_worker


class CandleWorkerScheduleTests(unittest.TestCase):
    def test_primary_unavailable_does_not_starve_four_separate_attempts(self):
        with tempfile.TemporaryDirectory() as name:
            folder=Path(name);stamp=1800000000.;clock=[0.];calls=[]
            def sleep(seconds):
                clock[0]+=seconds
            def refresh(chosen):
                self.assertEqual(chosen,folder.resolve())
                calls.append(clock[0])
                clock[0]+=4.3
                if len(calls)==4:(folder/'learning/stop.request').write_text('stop',encoding='utf-8')
            with patch.object(learning_worker.time,'time',side_effect=lambda:stamp+clock[0]), \
                 patch.object(learning_worker.time,'monotonic',side_effect=lambda:clock[0]), \
                 patch.object(learning_worker.time,'sleep',side_effect=sleep), \
                 patch.object(learning_worker,'run_cycle',return_value={'state':'unavailable'}), \
                 patch.object(learning_worker,'_publish_status'), \
                 patch.object(candle_learning,'refresh',side_effect=refresh):
                result=learning_worker.main(['--folder',str(folder),'--deadline',str(stamp+600)])
            self.assertEqual(result,0)
            self.assertEqual(len(calls),4)
            self.assertLess(calls[-1],300)

    def test_once_keeps_primary_only_contract(self):
        with tempfile.TemporaryDirectory() as name, \
             patch.object(learning_worker,'run_cycle',return_value={'state':'collecting'}), \
             patch.object(candle_learning,'refresh') as refresh:
            self.assertEqual(learning_worker.main(['--folder',name,'--once']),0)
            refresh.assert_not_called()

    def test_short_remaining_deadline_does_not_start_auxiliary_attempt(self):
        with tempfile.TemporaryDirectory() as name:
            clock=[0.];stamp=1800000000.
            def cycle(*args,**kwargs):
                clock[0]=54.
                return {'state':'collecting'}
            def sleep(seconds):
                clock[0]+=seconds
            with patch.object(learning_worker.time,'time',side_effect=lambda:stamp+clock[0]), \
                 patch.object(learning_worker.time,'monotonic',side_effect=lambda:clock[0]), \
                 patch.object(learning_worker.time,'sleep',side_effect=sleep), \
                 patch.object(learning_worker,'run_cycle',side_effect=cycle), \
                 patch.object(learning_worker,'_publish_status'), \
                 patch.object(candle_learning,'refresh') as refresh:
                self.assertEqual(learning_worker.main(['--folder',name,'--deadline',str(stamp+60)]),0)
            refresh.assert_not_called()


if __name__=='__main__':
    unittest.main()
