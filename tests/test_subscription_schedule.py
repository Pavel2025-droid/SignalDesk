"""Outgoing subscriptions keep progressing while recv repeatedly times out."""
from collections import deque
import math
import unittest

from signaldesk.signal_selection import CURRENCIES,is_currency_pair
from signaldesk.subscription_schedule import (
    ACTION_INTERVAL,PRIORITY_PAIRS,prioritize_subscriptions,receive_timeout,
)


class IdleSocket:
    """No frames or real sleeping: each recv consumes its configured timeout."""
    def __init__(self):
        self.now=0.0
        self.timeout=.25
        self.sent=[]

    def settimeout(self,value):
        self.timeout=value

    def send(self,symbol):
        self.sent.append((self.now,symbol))

    def recv(self):
        self.now+=self.timeout
        raise TimeoutError('synthetic idle socket')


def drain_idle(symbols,*,adaptive):
    socket=IdleSocket()
    actions=deque(prioritize_subscriptions(symbols) if adaptive else sorted(symbols))
    next_action=0.0
    while actions:
        if socket.now>=next_action:
            socket.send(actions.popleft())
            next_action=socket.now+(ACTION_INTERVAL if adaptive else .05)
        socket.settimeout(receive_timeout(socket.now,next_action,bool(actions)) if adaptive else .25)
        try:socket.recv()
        except TimeoutError:pass
    return socket


class SubscriptionScheduleTests(unittest.TestCase):
    def test_priority_active_pool_then_other_currencies_then_stocks_crypto(self):
        result=prioritize_subscriptions(['#AMAZON','BTCUSD','USDZAR_otc','AUDCAD_otc',
                                        'GBPUSD','USDJPY_otc','EURUSD_otc'])
        self.assertEqual(result,['EURUSD_otc','USDJPY_otc','GBPUSD',
                                 'AUDCAD_otc','USDZAR_otc','#AMAZON','BTCUSD'])
        self.assertTrue(all(is_currency_pair(s) for s in result[:5]))

    def test_priority_pool_preserves_authorized_order_without_adding_inactive_pairs(self):
        active=['USDJPY','EURUSD','USDJPY_otc','EURUSD_otc']
        result=prioritize_subscriptions(active)
        self.assertEqual(result,[s for s in PRIORITY_PAIRS if s in active])
        self.assertEqual(set(result),set(active))
        self.assertNotIn('GBPUSD_otc',result)

    def test_set_generator_and_duplicates_produce_same_native_symbols(self):
        values=['EURUSD_otc','#AMAZON','EURUSD_otc','AUDCAD_otc','GBPUSD']
        result=prioritize_subscriptions(values)
        self.assertEqual(result,prioritize_subscriptions(set(values)))
        self.assertEqual(result,prioritize_subscriptions(s for s in reversed(values)))
        self.assertEqual(len(result),4)
        self.assertIn('#AMAZON',result)

    def test_empty_queue_and_invalid_symbol_inputs(self):
        self.assertEqual(prioritize_subscriptions([]),[])
        for symbols in ('EURUSD',b'EURUSD',None,42,[None],[''],['   '],[123]):
            with self.subTest(symbols=symbols),self.assertRaises(ValueError):
                prioritize_subscriptions(symbols)

    def test_59_currency_subscriptions_finish_under_two_seconds_on_completely_idle_socket(self):
        symbols=[currency+'USD' for currency in sorted(CURRENCIES) if currency!='USD'][:59]
        self.assertEqual(len(symbols),59)
        self.assertTrue(all(is_currency_pair(s) for s in symbols))
        old=drain_idle(symbols,adaptive=False)
        new=drain_idle(symbols,adaptive=True)
        self.assertEqual(len(old.sent),59)
        self.assertEqual(len(new.sent),59)
        self.assertAlmostEqual(old.now,14.75)  # The old receive wait overrules .05 scheduling.
        self.assertLess(new.sent[-1][0],1.75)
        self.assertLess(new.now,2.0)  # Includes the final normal .25-second receive.
        gaps=[b[0]-a[0] for a,b in zip(new.sent,new.sent[1:])]
        self.assertTrue(all(ACTION_INTERVAL-.000001<=gap<=ACTION_INTERVAL+.001001 for gap in gaps))

    def test_many_hash_prefixed_stocks_no_longer_delay_first_currency(self):
        stocks=['#STOCK'+str(number).zfill(3) for number in range(80)]
        currencies=['USDJPY_otc','EURUSD_otc','GBPUSD_otc','AUDCAD_otc','USDZAR_otc']
        old=drain_idle(stocks+currencies,adaptive=False)
        new=drain_idle(stocks+currencies,adaptive=True)
        old_currency_times=[at for at,symbol in old.sent if is_currency_pair(symbol)]
        new_currency_times=[at for at,symbol in new.sent if is_currency_pair(symbol)]
        self.assertGreaterEqual(min(old_currency_times),20)
        self.assertEqual(min(new_currency_times),0)
        self.assertLess(max(new_currency_times),.13)
        self.assertEqual([symbol for _,symbol in new.sent[:3]],list(PRIORITY_PAIRS[:3]))

    def test_pending_receive_deadline_is_shorter_than_default(self):
        self.assertAlmostEqual(receive_timeout(100,100.03,True),.03)
        self.assertEqual(receive_timeout(100,101,True),.25)
        self.assertAlmostEqual(receive_timeout(-100,-99.97,True),.03)

    def test_already_due_action_never_uses_a_zero_timeout(self):
        self.assertEqual(receive_timeout(100,100,True),.001)
        self.assertEqual(receive_timeout(100,99,True),.001)
        self.assertEqual(receive_timeout(100,100.0001,True),.001)

    def test_finished_queue_restores_normal_receive_timeout(self):
        self.assertEqual(receive_timeout(100,100.03,False),.25)
        self.assertEqual(receive_timeout(100,99,False,default=.5),.5)
        self.assertEqual(receive_timeout(100,99,deque()),.25)

    def test_custom_positive_default_remains_an_upper_bound(self):
        self.assertEqual(receive_timeout(1,2,True,default=.1),.1)
        self.assertEqual(receive_timeout(1,0,True,default=.0005),.0005)

    def test_nonfinite_and_nonnumeric_clock_arguments_are_rejected(self):
        for name in ('now','next_action','default'):
            for invalid in (float('nan'),float('inf'),-float('inf'),True,None,'0.03'):
                args=dict(now=1,next_action=1.03,pending=True,default=.25)
                args[name]=invalid
                with self.subTest(name=name,invalid=invalid),self.assertRaises(ValueError):
                    receive_timeout(**args)
        for default in (0,-.1):
            with self.subTest(default=default),self.assertRaises(ValueError):
                receive_timeout(1,2,False,default=default)

    def test_extreme_finite_clock_difference_stays_a_finite_bounded_wait(self):
        for now,next_action in ((1e308,-1e308),(-1e308,1e308)):
            with self.subTest(now=now):
                value=receive_timeout(now,next_action,True)
                self.assertTrue(math.isfinite(value))
                self.assertGreater(value,0)
                self.assertLessEqual(value,.25)


if __name__=='__main__':unittest.main()
