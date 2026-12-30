"""Queue decisions on disposable SQLite databases, without service calls."""
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from npu_pool.server import dynamic,queue


class Admission(unittest.TestCase):
    def setUp(self):
        self.cfg=dict(preset="aggressive",min_external_idle_s=180,host_presets={},blacklist=[])
        self.rows={f"h{i}":dict(arch="A5" if i<4 else "A3",known=True,eligible=True,
                                external_idle_s=600) for i in range(5)}
        self.snap=dict(config=self.cfg,rows=self.rows)
        for tick in (100,120,140,160):self.tick(tick)
        self.job=dict(retry_on_conflict=1,explicit_retry=1,attempts=0,max_attempts=3,
                      effective_minutes=36,model="Ascend950DT")
        self.standard=dict(tier="long",expected_minutes=36,admitted=[],action="wait",
                           deferred={"h1":["busyness=0.55>0.52"],"h2":["risk=70%>60%"]})

    def tick(self,t):
        self.snap["time"]=t
        self.snap["dynamic"]=dynamic.observe(self.snap,self.snap.get("dynamic"),t)
        return self.snap["dynamic"]["A5"]["relaxed"]

    def eligible(self,**kw):
        return dynamic.relax(self.snap,self.cfg,dict(self.job,**kw),self.standard,161,set(),[])

    def test_stability_and_isolation(self):
        self.assertTrue(self.snap["dynamic"]["A5"]["relaxed"])
        self.assertFalse(self.snap["dynamic"]["A3"]["relaxed"])
        for h in ("h1","h2"):self.rows[h]["eligible"]=False
        self.assertTrue(self.tick(170))
        self.rows["h0"]["eligible"]=False
        self.assertFalse(self.tick(180))
        self.rows["h0"]["eligible"]=True
        self.assertFalse(self.tick(190))

    def test_freshness_and_eligibility(self):
        self.assertEqual(self.eligible(),["h1","h2"])
        self.assertFalse(self.eligible(explicit_retry=0))
        self.assertFalse(self.eligible(retry_on_conflict=0,retry_on_failure=1))
        self.assertFalse(self.eligible(attempts=2))
        self.assertFalse(self.eligible(max_attempts=1))
        self.assertFalse(self.eligible(stop_at_epoch=170))
        self.assertFalse(self.tick(197))
        self.assertFalse(dynamic.fresh(self.snap,228))

    def test_host_constraints(self):
        self.assertEqual(self.eligible(only_host="h2"),["h2"])
        self.cfg["host_presets"]["h1"]="conservative"
        self.assertEqual(self.eligible(),["h2"])
        self.assertFalse(self.eligible(exclude_hosts_json='["h2"]'))
        self.cfg["blacklist"]=["h2"]
        self.assertFalse(self.eligible())
        self.cfg["dynamic_admission"]=False
        self.assertFalse(self.tick(170))

    def test_earlier_contention(self):
        self.assertFalse(dynamic.relax(self.snap,self.cfg,self.job,self.standard,161,set(),[self.job]))
        self.assertEqual(dynamic.relax(self.snap,self.cfg,self.job,self.standard,161,{"h1"},
                        [dict(self.job,only_host="h1")]),["h2"])

    def test_queue_grants_and_rollback(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/"test.db"
            db=sqlite3.connect(path)
            try:
                queue.initialize(db)
                queue.initialize(db)
                mgr=queue.ReservationManager(path,None,None,None,None)
                db.execute("""insert into reservations(id,status,project,task_key,program,argv_redacted,
                  declared_minutes,effective_minutes,hard_cap_minutes,created_at,updated_at,model,
                  retry_on_conflict,explicit_retry) values
                  ('r1','queued','p1','x','task','cmd',36,36,70,1,1,'Ascend950DT',1,0)""")
                db.commit()
                with patch.object(mgr,"_submit_worker") as worker,patch.object(mgr,"_admission",return_value=self.standard),patch.object(queue.time,"time",return_value=161):
                    self.assertFalse(mgr._admit(db,self.snap,self.cfg,161))
                    db.execute("update reservations set explicit_retry=1 where id='r1'")
                    db.commit()
                    self.assertEqual(mgr._admit(db,self.snap,self.cfg,161),1)
                    self.assertTrue(worker.call_args.args[1]["dynamic_grant"])
                    self.assertEqual(db.execute("select assigned_host,dynamic_grant from reservations").fetchone(),("h1",1))
            finally:db.close()


    def test_explicit_choice_is_not_inferred_from_server_default(self):
        with tempfile.TemporaryDirectory() as folder,patch.object(queue.registry,"workdir_for",return_value="/project"):
            path=Path(folder)/"local.db"
            db=sqlite3.connect(path)
            queue.initialize(db)
            db.close()
            mgr=queue.ReservationManager(path,lambda:{"queue":{}},None,None,None)
            for i,extra in enumerate(({},dict(retry_on_conflict=False),dict(retry_on_conflict=True))):
                row=mgr.submit(dict(argv=["bash","example",str(i)],expected_minutes=36,**extra))
                self.assertEqual(bool(row["explicit_retry"]),i==2)
                self.assertEqual(bool(row["retry_on_conflict"]),i!=1)
                self.assertFalse(row["dynamic_grant"])
