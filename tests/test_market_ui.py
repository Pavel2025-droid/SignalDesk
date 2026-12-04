import unittest

from signaldesk.market_ui import market_rows


class MarketRowsTests(unittest.TestCase):
    def setUp(self):
        self.catalog = [
            {'symbol':'EURUSD_otc', 'name':'EUR/USD OTC', 'available':True},
            {'symbol':'#AAPL', 'name':'Apple', 'available':False},
            {'symbol':'BTCUSD', 'name':'Bitcoin', 'available':True},
        ]

    def test_freshness_is_computed_for_each_asset(self):
        latest = {
            'EURUSD_otc': {'ts':1000, 'price':1.1, 'received_monotonic':10},
            'BTCUSD': {'ts':900, 'price':60000, 'received_monotonic':10},
            '#AAPL': {'ts':1000, 'price':200, 'received_monotonic':10},
        }
        rows, counts = market_rows(self.catalog,latest,'live',utc=1001,monotonic=11)
        values = {r['symbol']:r for r in rows}
        self.assertEqual(values['EURUSD_otc']['status'],'Онлайн')
        self.assertEqual(values['BTCUSD']['status'],'Нет свежих')
        self.assertEqual(values['#AAPL']['status'],'Закрыт')
        self.assertEqual(counts,{'total':3,'available':2,'fresh':1})

    def test_search_keeps_whole_catalog_counts(self):
        rows, counts = market_rows(self.catalog,{},'waiting','apple',utc=1001,monotonic=11)
        self.assertEqual([r['symbol'] for r in rows],['#AAPL'])
        self.assertEqual(counts,{'total':3,'available':2,'fresh':0})
        self.assertEqual(market_rows(self.catalog,{},'waiting','eurusd')[0][0]['symbol'],'EURUSD_otc')

    def test_disconnection_never_displays_recent_price_as_online(self):
        latest = {'BTCUSD':{'ts':1000,'price':60000,'received_monotonic':10}}
        rows, counts = market_rows(self.catalog,latest,'stopped',utc=1001,monotonic=11)
        self.assertFalse(any(r['fresh'] for r in rows))
        self.assertEqual(counts['fresh'],0)

    def test_empty_missing_and_invalid_quotes_are_displayable(self):
        self.assertEqual(market_rows([],{},'stopped')[1]['total'],0)
        latest = {'BTCUSD':{'ts':float('nan'),'price':float('nan')}}
        rows, _ = market_rows(self.catalog,latest,'live',utc=1001,monotonic=11)
        bitcoin = next(r for r in rows if r['symbol']=='BTCUSD')
        self.assertEqual((bitcoin['price'],bitcoin['age'],bitcoin['status']),('—','—','Ожидание'))


if __name__ == '__main__':
    unittest.main()
