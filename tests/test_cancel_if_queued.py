"""Race checks use disposable DB files. No service or network."""
import sqlite3
from pathlib import Path
import tempfile
from unittest import TestCase, mock
from npu_pool.server import queue as q
from npu_pool.client import cli


class TestConditional(TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path=Path(tmp.name)/'test.sqlite3'
        self.db=sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        q.initialize(self.db)
        self.do("""insert into reservations(id,status,project,task_key,program,argv_redacted,
          declared_minutes,effective_minutes,hard_cap_minutes,created_at,updated_at)
          values ('res_a','queued','project','test','bash','redacted',5,5,10,1,1)""")
        self.m=self.manager()
        self.req=dict(request_id="first",attempts=0,queue_revision=1,project="project",task_key="test")

    def manager(self):
        return q.ReservationManager(self.path,None,None,None,None)

    def do(self,sql):
        r=self.db.execute(sql)
        self.db.commit()
        return r.rowcount

    def cancel(self,**kw):
        return self.m.cancel_if_queued("res_a",dict(self.req,**kw))

    def test_cancel_wins_and_replays(self):
        a=self.cancel()
        self.assertTrue(a['changed'])
        self.assertEqual(self.do("update reservations set status='admitted' where status='queued'"),0)
        self.assertEqual(self.manager().cancel_if_queued("res_a",self.req),a)
        with self.assertRaises(ValueError):self.cancel(attempts=1)

    def test_admit_wins_and_back_to_queue(self):
        self.do("update reservations set status='admitted'")
        old=self.cancel()
        self.assertFalse(old["changed"])
        self.do("update reservations set status='queued'")
        self.assertEqual(self.m.get("res_a")["queue_revision"],2)
        self.assertEqual(self.cancel(),old)
        self.assertFalse(self.cancel(request_id='stale')["changed"])
        self.assertTrue(self.cancel(request_id='second',queue_revision=2)["changed"])

    def test_owner_and_worker(self):
        with self.assertRaises(ValueError):self.cancel(project='unit')
        with self.assertRaises(ValueError):self.cancel(task_key='other')
        self.do("update reservations set status='running', attempts=1")
        self.assertFalse(self.cancel(attempts=1)["changed"])
        self.assertEqual(self.m.get("res_a")['status'],'running')

    def test_active_lease_and_old_attempt(self):
        self.do("""insert into runs(lease_id,reservation_id,host,project,task_key,program,argv_redacted,
             declared_minutes,effective_minutes,hard_cap_minutes,admission_tier,started_at,outcome)
             values ('l','res_a','node','project','test','bash','text',5,5,10,'short',2,'running')""")
        self.assertFalse(self.cancel()['changed'])
        self.do("update runs set ended_at=3,outcome='external_conflict',exit_code=76,runtime_s=1")
        self.do("update reservations set attempts=1,last_exit_code=76,current_lease_id='l',started_at=2")
        self.assertFalse(self.cancel(request_id='mismatch')['changed'])
        self.assertTrue(self.cancel(request_id='right',attempts=1)['changed'])
        self.assertEqual(self.db.execute('select runtime_s from runs').fetchone()[0],1)

    def test_legacy_server_does_not_fallback(self):
        with mock.patch.object(cli,'_health',return_value={'service':'old'}),mock.patch.object(cli,'api') as api:
            self.assertEqual(cli.main(['--cancel-if-queued','res_a','--request-id','x','--project','project',
                '--task-key','test','--queue-revision','1','--expected-attempts','0']),2)
            api.assert_not_called()
