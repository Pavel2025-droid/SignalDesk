"""Local visibility is optional, bounded and never grants execution."""
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

from signaldesk import health, operations, signal_dashboard


class HealthTests(unittest.TestCase):
    def setUp(self):
        self.now=1797572107.
        self.stamp=datetime.fromtimestamp(self.now,timezone.utc).isoformat()
        def service(**data):
            return dict(stale=False,details=data)
        self.snapshot=dict(services=dict(
            quotes=service(state='collecting',fresh_assets=7,available=10,private='SECRET'),
            telegram=service(error_code='SOURCE_POLL_BUDGET_EXCEEDED'),
            control=service(manual_pause=False,error_code='TELEGRAM_TRANSPORT_ERROR'),
            telegram_analytics=service(version='v',state='ready',source_key='source',evaluated_at=self.now,paused_scopes=1),
            evaluation=service(reason='SHADOW_EVALUATION_BUDGET_EXCEEDED')),
            telegram_evaluation=dict(version='v',source_key='source',as_of=self.now,sent_without_prediction_24h=491,
            windows={'24h':dict(total=0,n=0,wins=0,losses=0,ties=0,rejected=0,pending=0,unit_ev=99)}))
        self.selection=dict(at_utc=self.stamp,slots={},finishing={'a':{},'b':{}},source_key='source',
            candidate_admission=dict(as_of=self.now,candidates_tested=20,admitted=0,rejected=20,
            reason_counts={'ADMISSION_NON_POSITIVE_ADJUSTED_EV':20,'OTHER_PRIVATE_FIELD':'SECRET'}))

    def build(self):
        return health.build(self.snapshot,self.selection,'source',self.now)

    def test_message_categories_are_separate_from_zero_verified_outcomes(self):
        metrics=self.snapshot['telegram_evaluation']
        metrics['message_categories_24h']=dict(forecast=2,emergency_observation=480,unknown=9,
            acknowledged=491,scope='this_source_acknowledged_messages',counts_are_messages_not_forecasts=True)
        metrics['service_dispatch_24h']=dict(acknowledged=17,
            scope='notice_dispatch_all_sources_not_attributed_to_this_analysis')
        doc=self.build();text='\n'.join(health.describe(doc))
        self.assertEqual(doc['telegram']['message_categories_24h']['forecast'],2)
        self.assertEqual(doc['signals']['24h']['n'],0)
        self.assertIn('наблюдения о скачке 480',text)
        self.assertIn('по всем источникам отдельно — 17',text)
        self.assertIn('не равнозначно',text)
        metrics['message_categories_24h']['acknowledged']=999
        self.assertIsNone(self.build()['telegram']['message_categories_24h'])
        metrics['source_key']='other'
        self.assertIsNone(self.build()['telegram']['service_dispatch_24h'])

    def test_holdout_exposure_is_allowlisted_and_not_independent_sample_size(self):
        details=dict(candidate_id='shadow_sma_meta_logistic_v1_'+'a'*20,
                     holdout=dict(n=3000,temporal_exposure=dict(rows=3000,joint_minutes=21,
                        joint_utc_hours=1,joint_utc_days=1,max_rows_per_minute=145,private='SECRET')))
        self.snapshot['services']['learning']=dict(details=details,stale=False)
        doc=self.build();exposure=doc['learning']['holdout_exposure']
        self.assertEqual(exposure['joint_minutes'],21)
        self.assertNotIn('private',exposure)
        self.assertIn('не оценён','\n'.join(health.model_lines(doc['learning'])))
        details['holdout']['temporal_exposure']['rows']=9999
        self.assertIsNone(self.build()['learning']['holdout_exposure'])

    def test_separate_messages_slots_and_outcomes(self):
        d=self.build()
        self.assertEqual(d['selection']['finishing'],2)
        self.assertEqual(d['selection']['slots'],0)
        self.assertEqual(d['telegram']['auto_pause_scopes'],1)
        self.assertIs(d['telegram']['manual_pause'],False)
        self.assertEqual(d['telegram']['sent_without_prediction_24h'],491)
        self.assertEqual(d['signals']['24h']['total'],0)
        self.assertIsNone(d['signals']['24h']['unit_ev'])
        self.assertFalse(d['eligible_for_live'] or d['trading_enabled'])
        self.assertNotIn('SECRET',json.dumps(d))
        self.assertTrue(any('20' in s for s in d['findings']))
        self.assertTrue(any('3 из 10' in s for s in d['findings']))
        self.assertTrue(any('SHADOW' in s for s in d['findings']))

    def test_stale_selection_future_and_mismatched_source(self):
        for ts in (self.now-91,self.now+100,None,False,float('nan')):
            self.selection['candidate_admission']['as_of']=ts
            self.assertIsNone(self.build()['selection'])
        self.selection['candidate_admission']['as_of']=self.now
        self.selection['source_key']='some_other_session'
        self.assertIsNone(self.build()['selection'])

    def test_wrong_report_must_not_look_empty(self):
        self.snapshot['telegram_evaluation']['source_key']='another'
        d=self.build()
        self.assertNotIn('24h',d['signals'])
        self.assertIsNone(d['telegram']['sent_without_prediction_24h'])
        self.assertIsNone(d['telegram']['auto_pause_scopes'])

    def test_pending_snapshot_and_inconsistent_counts_not_shown(self):
        status=self.snapshot['services']['telegram_analytics']['details']
        status['state']='partial'
        self.assertEqual(self.build()['signals'],{})
        status['state']='ready'
        self.snapshot['telegram_evaluation']['windows']['24h']['n']=1
        self.assertEqual(self.build()['signals'],{})

    def test_stale_quotes_and_control_not_zero(self):
        for k in ('control','quotes'):
            self.snapshot['services'][k]['stale']=True
        d=self.build()
        self.assertIsNone(d['quotes']['fresh_assets'])
        self.assertIsNone(d['telegram']['manual_pause'])

    def test_local_panel_without_network_script_or_sensitive_values(self):
        shown=signal_dashboard.render({}, {}, diagnostics=self.build())
        self.assertIn('Проверка сигналов',shown)
        self.assertIn('491',shown)
        for hidden in ('SECRET','<script','https://','http://'):
            self.assertNotIn(hidden,shown)

    def test_only_selected_analysis_writes_health(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            folder=root/'analysis'/'example'
            folder.mkdir(parents=True)
            data=self.build()
            self.assertFalse(operations._publish_health(root,folder,data))
            (root/'active_analysis_session.json').write_text(json.dumps(dict(folder=str(folder),trading_enabled=False)))
            self.assertFalse(operations._publish_health(root,folder.parent/'other',data))
            self.assertTrue(operations._publish_health(root,folder,data))
            self.assertEqual(json.loads((root/'status/health.json').read_text(encoding='utf-8-sig')),data)

    def test_malformed_data_never_echoed(self):
        doc=health.build({}, {'candidate_admission':'SECRET'}, 's',self.now)
        self.assertFalse(doc['signals'])
        self.assertTrue(health.describe(doc))
        self.assertNotIn('SECRET',json.dumps(doc))
