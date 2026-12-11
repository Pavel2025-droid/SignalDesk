"""Calendar history and bounded HTTP using temporary SQLite and fake transport."""
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
import urllib.error

from signaldesk import news_calendar as cal


def event(**updates):
    return dict(dict(title='CPI m/m',country='USD',date='2026-11-26T08:30:00-05:00',
                     impact='High',forecast='0.3%',previous='0.2%'),**updates)


class Response(io.BytesIO):
    def __init__(self, rows=None, body=None):
        super().__init__(body if body is not None else json.dumps(rows).encode())
        self.status = 200
        self.headers = {'ETag':'"v1"','Last-Modified':'Thu, 26 Nov 2026 00:00:00 GMT'}

    def geturl(self):
        return cal.FEED_URL


class CalendarTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)/'calendar.sqlite3'
        self.store = cal.CalendarStore(self.path)
        self.addCleanup(self.store.close)
        self.time = datetime.fromisoformat('2026-11-26T00:00:00+00:00').timestamp()
        self.scheduled = datetime.fromisoformat(event()['date']).timestamp()

    def events(self,as_of=None):
        return self.store.events(as_of=self.time if as_of is None else as_of,
                                 start=self.time-86400,end=self.time+86400)

    def test_timezone_currency_impact_values_and_no_actual_are_preserved(self):
        self.store.ingest([event(actual='9.9%'),event(country='All',title='Bank Holiday',impact='Holiday')],self.time)
        rows=self.events()
        usd=next(row for row in rows if row['currency']=='USD')
        self.assertEqual(usd['scheduled_ts'],self.scheduled)
        self.assertEqual(datetime.fromtimestamp(usd['scheduled_ts'],timezone.utc).hour,13)
        self.assertEqual((usd['forecast'],usd['previous'],usd['actual']),('0.3%','0.2%',None))
        self.assertTrue(usd['seen_before_event'])
        self.assertEqual(next(row for row in rows if row['currency']=='ALL')['impact'],'HOLIDAY')

    def test_observations_before_first_receipt_are_never_available(self):
        self.store.ingest([event()],self.time)
        self.assertEqual(self.events(self.time-1),[])
        self.assertEqual(self.store.health(as_of=self.time-1)['status'],'unavailable')

    def test_revision_retains_identity_and_asof_schedule_and_values(self):
        self.store.ingest([event()],self.time)
        key=self.events()[0]['event_key']
        self.store.ingest([event(date='2026-11-26T09:00:00-05:00',forecast='0.4%')],self.time+100)
        before=self.events(self.time+99)[0]
        after=self.events(self.time+100)[0]
        self.assertEqual(after['event_key'],key)
        self.assertEqual((before['scheduled_ts'],before['forecast']),(self.scheduled,'0.3%'))
        self.assertEqual(after['forecast'],'0.4%')
        self.assertEqual(after['scheduled_ts'],self.scheduled+1800)
        self.assertEqual(after['first_seen_ts'],self.time)

    def test_repeated_snapshot_is_one_event_and_same_timestamp_is_idempotent(self):
        one=self.store.ingest([event(),event()],self.time)
        two=self.store.ingest([event()],self.time)
        self.assertEqual(one['added'],1)
        self.assertEqual(two['added'],0)
        self.assertEqual(len(self.events()),1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM calendar_observations').fetchone()[0],1)

    def test_unchanged_fetches_keep_current_revision_first_seen(self):
        self.store.ingest([event()],self.time)
        self.store.ingest([event()],self.time+60)
        current=self.events(self.time+60)[0]
        self.assertEqual(current['revision_first_seen_ts'],self.time)
        self.assertEqual(current['last_seen_ts'],self.time+60)
        self.store.ingest([event(forecast='0.4%')],self.time+100)
        self.store.ingest([event(forecast='0.4%')],self.time+200)
        current=self.events(self.time+200)[0]
        self.assertEqual(current['first_seen_ts'],self.time)
        self.assertEqual(current['revision_first_seen_ts'],self.time+100)
        self.assertEqual(self.events(self.time+99)[0]['revision_first_seen_ts'],self.time)

    def test_schedule_moved_earlier_after_event_does_not_look_known_before_event(self):
        self.store.ingest([event(date='2026-11-26T10:00:00-05:00')],self.time)
        revised_at=self.scheduled+120
        self.store.ingest([event()],revised_at)
        current=self.events(revised_at)[0]
        self.assertEqual(current['revision_first_seen_ts'],revised_at)
        self.assertEqual(current['first_seen_ts'],self.time)
        self.assertFalse(current['seen_before_event'])
        self.assertEqual(self.events(self.scheduled)[0]['scheduled_ts'],self.scheduled+5400)

    def test_forecast_revision_and_reversion_start_new_contiguous_versions(self):
        self.store.ingest([event()],self.time)
        revised=self.scheduled+5
        self.store.ingest([event(forecast='1.1%')],revised)
        self.assertFalse(self.events(revised)[0]['seen_before_event'])
        self.assertEqual(self.events(revised)[0]['revision_first_seen_ts'],revised)
        self.store.ingest([event()],revised+60)
        self.assertEqual(self.events(revised+60)[0]['revision_first_seen_ts'],revised+60)
        self.assertFalse(self.events(revised+60)[0]['seen_before_event'])

    def test_other_semantic_changes_and_reappearance_reset_revision_clock(self):
        self.store.ingest([event()],self.time)
        for index,changes in enumerate(({'previous':'0.1%'},{'impact':'Low'},{'title':'CPI M/M'}),1):
            at=self.time+index*60
            self.store.ingest([event(**changes)],at)
            self.assertEqual(self.events(at)[0]['revision_first_seen_ts'],at)
        self.store.ingest([event(title='Retail Sales')],self.time+240)
        self.store.ingest([event()],self.time+300)
        self.assertEqual(self.events(self.time+300)[0]['revision_first_seen_ts'],self.time+300)

    def test_event_imported_after_release_is_labeled_late(self):
        late=self.scheduled+100
        self.store.ingest([event()],late)
        row=self.events(late)[0]
        self.assertFalse(row['seen_before_event'])
        self.assertEqual(self.events(self.scheduled),[])

    def test_conflicting_same_time_revision_is_not_silently_lost(self):
        self.store.ingest([event()],self.time)
        with self.assertRaises(cal.CalendarError):
            self.store.ingest([event(forecast='9.9%')],self.time)
        self.assertEqual(self.events()[0]['forecast'],'0.3%')

    def test_withdrawn_future_event_disappears_only_after_new_snapshot(self):
        self.store.ingest([event(),event(title='Retail Sales')],self.time)
        self.store.ingest([event(title='Retail Sales')],self.time+60)
        self.assertEqual(len(self.events(self.time+59)),2)
        self.assertEqual([row['title'] for row in self.events(self.time+60)],['Retail Sales'])

    def test_weekly_rollover_retains_old_past_events(self):
        self.store.ingest([event()],self.time)
        next_week=self.time+7*86400
        self.store.ingest([event(date='2026-12-03T08:30:00-05:00')],next_week)
        rows=self.store.events(as_of=next_week,start=self.time,end=next_week+86400)
        self.assertEqual(len(rows),2)

    def test_invalid_batch_is_atomic_and_keeps_prior_calendar(self):
        self.store.ingest([event()],self.time)
        for invalid in (event(date='2026-11-26T08:30:00'),event(impact='urgent'),
                        event(country='US'),event(forecast='x'*121),event(title='')):
            with self.subTest(invalid=invalid),self.assertRaises(cal.CalendarError):
                self.store.ingest([event(title='Other event'),invalid],self.time+1)
        self.assertEqual(len(self.events(self.time+1)),1)

    def test_conflicting_duplicate_is_rejected_before_writing(self):
        with self.assertRaises(cal.CalendarError):
            self.store.ingest([event(),event(forecast='99%')],self.time)
        self.assertEqual(self.events(),[])

    def test_same_title_currency_day_at_two_times_are_distinct_occurrences(self):
        early=event(title='ECB President Lagarde Speaks',country='EUR',date='2026-11-26T09:30:00-05:00')
        late=dict(early,date='2026-11-26T11:30:00-05:00')
        result=self.store.ingest([early,late],self.time)
        rows=self.events()
        self.assertEqual(result['events'],2)
        self.assertEqual(len({row['event_key'] for row in rows}),2)
        self.assertEqual(rows[1]['scheduled_ts']-rows[0]['scheduled_ts'],7200)
        self.assertTrue(all(':at:' in row['event_key'] for row in rows))
        self.store.ingest([late,early],self.time+60)
        self.assertEqual([row['event_key'] for row in self.events(self.time+60)],[row['event_key'] for row in rows])
        self.assertTrue(all(row['first_seen_ts']==self.time for row in self.events(self.time+60)))

    def test_new_occurrence_does_not_inherit_legacy_occurrence_provenance(self):
        early=event(date='2026-11-26T09:30:00-05:00')
        late=event(date='2026-11-26T11:30:00-05:00')
        self.store.ingest([early],self.time)
        old=self.events()[0]
        self.store.ingest([late,early],self.time+60)
        rows=self.events(self.time+60)
        self.assertEqual(rows[0]['event_key'],old['event_key'])
        self.assertEqual(rows[0]['first_seen_ts'],self.time)
        self.assertEqual(rows[0]['revision_first_seen_ts'],self.time)
        self.assertEqual(rows[1]['first_seen_ts'],self.time+60)
        self.assertEqual(rows[1]['revision_first_seen_ts'],self.time+60)
        self.assertEqual(len(self.events(self.time+59)),1)

    def test_timed_occurrence_keeps_identity_after_another_is_withdrawn(self):
        early=event(date='2026-11-26T09:30:00-05:00')
        late=event(date='2026-11-26T11:30:00-05:00')
        self.store.ingest([early,late],self.time)
        late_key=self.events()[1]['event_key']
        self.store.ingest([late],self.time+60)
        self.assertEqual(len(self.events(self.time+60)),1)
        self.assertEqual(self.events(self.time+60)[0]['event_key'],late_key)
        self.assertEqual(self.events(self.time+60)[0]['first_seen_ts'],self.time)
        self.assertEqual(len(self.events(self.time+59)),2)

    def test_ambiguous_time_change_after_multiple_occurrences_gets_new_provenance(self):
        early=event(date='2026-11-26T09:30:00-05:00')
        late=event(date='2026-11-26T11:30:00-05:00')
        self.store.ingest([early,late],self.time)
        old_keys={row['event_key'] for row in self.events()}
        self.store.ingest([event(date='2026-11-26T12:30:00-05:00')],self.time+60)
        rows=self.events(self.time+60)
        self.assertEqual(len(rows),1)
        self.assertNotIn(rows[0]['event_key'],old_keys)
        self.assertEqual(rows[0]['first_seen_ts'],self.time+60)
        self.assertEqual(rows[0]['revision_first_seen_ts'],self.time+60)

    def test_health_becomes_stale_without_successful_checks(self):
        self.store.ingest([event()],self.time)
        self.assertEqual(self.store.health(self.time)['status'],'ok')
        self.assertEqual(self.store.health(self.time+cal.STALE_AFTER+1)['status'],'stale')

    def test_seed_uses_existing_download_and_does_not_request_until_hour(self):
        opener=Mock()
        sync=cal.CalendarSync(self.store,opener,clock=lambda:self.time)
        sync.seed(json.dumps([event()]).encode(),self.time,etag='"seed"',last_modified='date')
        self.assertFalse(sync.sync(self.time+3599)['requested'])
        opener.assert_not_called()
        opener.open.assert_not_called()
        opener.open.return_value=Response([event()])
        self.assertEqual(sync.sync(self.time+3600)['status'],'updated')
        request=opener.open.call_args.args[0]
        self.assertEqual(request.full_url,cal.FEED_URL)
        self.assertEqual(request.get_header('If-none-match'),'"seed"')
        self.assertEqual(opener.open.call_args.kwargs['timeout'],10)

    def test_received_time_is_after_body_read_across_release_boundary(self):
        start=datetime.fromisoformat('2026-11-26T12:59:58+00:00').timestamp()
        received=start+6
        clock=[start]
        response=Response([event(date='2026-11-26T13:00:00+00:00')])
        original=response.read

        def read(size):
            body=original(size)
            clock[0]=received
            return body

        response.read=read
        opener=Mock();opener.open.return_value=response
        result=cal.CalendarSync(self.store,opener,clock=lambda:clock[0]).sync(start)
        self.assertEqual(result['received_at'],received)
        self.assertEqual(self.events(start+2),[])
        current=self.events(received)[0]
        self.assertEqual(current['first_seen_ts'],received)
        self.assertEqual(current['revision_first_seen_ts'],received)
        self.assertFalse(current['seen_before_event'])
        self.assertEqual(self.store.health(received)['last_success'],received)

    def test_304_health_is_observed_only_after_reply(self):
        opener=Mock()
        sync=cal.CalendarSync(self.store,opener,clock=lambda:self.time+3606)
        sync.seed(json.dumps([event()]).encode(),self.time)
        opener.open.side_effect=urllib.error.HTTPError(cal.FEED_URL,304,'Not modified',{},None)
        self.assertEqual(sync.sync(self.time+3600)['received_at'],self.time+3606)
        self.assertEqual(self.store.health(self.time+3605)['last_success'],self.time)
        self.assertEqual(self.store.health(self.time+3606)['last_success'],self.time+3606)

    def test_restart_preserves_fetch_reservation(self):
        opener=Mock()
        opener.open.return_value=Response([event()])
        self.assertEqual(cal.CalendarSync(self.store,opener,clock=lambda:self.time).sync(self.time)['status'],'updated')
        another=cal.CalendarStore(self.path)
        try:
            self.assertFalse(cal.CalendarSync(another,opener,clock=lambda:self.time).sync(self.time+1)['requested'])
        finally:
            another.close()
        self.assertEqual(opener.open.call_count,1)

    def test_304_confirms_cached_health_without_losing_events(self):
        opener=Mock()
        sync=cal.CalendarSync(self.store,opener,clock=lambda:self.time)
        sync.seed(json.dumps([event()]).encode(),self.time)
        opener.open.side_effect=urllib.error.HTTPError(cal.FEED_URL,304,'Not modified',{},None)
        result=sync.sync(self.time+3600)
        self.assertEqual(result['status'],'not_modified')
        self.assertEqual(self.store.health(self.time+3600)['age_seconds'],0)
        self.assertEqual(len(self.events(self.time+3600)),1)

    def test_304_without_cache_is_error(self):
        opener=Mock()
        opener.open.side_effect=urllib.error.HTTPError(cal.FEED_URL,304,'Not modified',{},None)
        result=cal.CalendarSync(self.store,opener,clock=lambda:self.time).sync(self.time)
        self.assertEqual(result['error'],'CALENDAR_EMPTY_304')

    def test_failure_keeps_prior_events_and_honors_retry_after_and_asof_health(self):
        opener=Mock()
        sync=cal.CalendarSync(self.store,opener,clock=lambda:self.time)
        sync.seed(json.dumps([event()]).encode(),self.time)
        opener.open.side_effect=urllib.error.HTTPError(cal.FEED_URL,429,'arbitrary body',{'Retry-After':'7200'},None)
        result=sync.sync(self.time+3600)
        self.assertEqual(result['next_fetch_at'],self.time+10800)
        self.assertEqual(result['error'],'CALENDAR_HTTP_429')
        self.assertEqual(self.store.health(self.time+3600)['status'],'stale')
        self.assertEqual(self.store.health(self.time+3599)['status'],'ok')
        self.assertEqual(len(self.events(self.time+3600)),1)
        self.assertFalse(sync.sync(self.time+7200)['requested'])

    def test_html_redirect_and_oversize_responses_do_not_replace_calendar(self):
        self.store.ingest([event()],self.time)
        for index,body in enumerate((b'<html>denied</html>',b'x'*(cal.MAX_BYTES+1))):
            opener=Mock()
            opener.open.return_value=Response(body=body)
            result=cal.CalendarSync(self.store,opener,clock=lambda:self.time).sync(self.time+(index+1)*21600)
            self.assertEqual(result['status'],'error')
        self.assertEqual(len(self.events(self.time+43200)),1)
        handler=cal._NoRedirect()
        self.assertIsNone(handler.redirect_request(None,None,302,'',{},'https://other.example'))

    def test_header_injection_is_not_sent_and_response_redirect_is_rejected(self):
        opener=Mock()
        sync=cal.CalendarSync(self.store,opener,clock=lambda:self.time)
        sync.seed(json.dumps([event()]).encode(),self.time,etag='one\r\ntwo')
        response=Response([event()]);response.geturl=lambda:'https://other.example'
        opener.open.return_value=response
        result=sync.sync(self.time+3600)
        self.assertEqual(result['error'],'CALENDAR_REDIRECT_REJECTED')
        self.assertIsNone(opener.open.call_args.args[0].get_header('If-none-match'))


if __name__=='__main__':
    unittest.main()
