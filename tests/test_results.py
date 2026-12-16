import unittest,json
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];REPORT=ROOT/'reports'
def read(name):return json.loads((REPORT/name).read_text(encoding='utf-8'))
class Results(unittest.TestCase):
 def test_kubernetes_real(self):self.assertTrue(read('results.json')['actual_kubernetes_execution'])
 def test_same_work(self):self.assertTrue(read('results.json')['same_work_verified'])
 def test_delta_time_travel(self):self.assertTrue(read('delta.json')['time_travel_test_passed'])
 def test_local_dvc(self):self.assertTrue(read('dvc.json')['actual_dvc']);self.assertFalse(read('dvc.json')['git_add_commit_push_performed'])
 def test_rollback(self):self.assertTrue(read('safe-deploy.json')['rollback_command_executed']);self.assertTrue(read('safe-deploy.json')['old_ready_replica_preserved'])
 def test_gpu_manifest_only(self):self.assertTrue(read('results.json')['gpu_client_validation']);self.assertFalse(read('results.json')['gpu_executed'])
 def test_dynamic_profile(self):self.assertEqual(read('results.json')['profiles'][1]['dynamic_allocation'],'true')
 def test_no_production_sla_claim(self):self.assertFalse(read('results.json')['long_term_sla_proven'])
if __name__=='__main__':unittest.main()
