"""First load only. Run under approved operator identity with source snapshot permissions."""
import argparse
from common import checkpoint, seal_snapshot, wait_fence, run_pipeline
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--snapshot-id',help='Resume with an existing sealed snapshot ID after a failed first load');p.add_argument('--confirm',action='store_true',required=True);a=p.parse_args()
    if checkpoint(): raise SystemExit('Warehouse already initialized. Never reset a checkpoint automatically.')
    sid=a.snapshot_id or seal_snapshot()
    print('Bootstrap snapshot ID:',sid,flush=True)
    if a.snapshot_id: wait_fence(sid)
    run_pipeline('PL_RETAIL_MASTER',{'bootstrap_id':sid})
    if not checkpoint(): raise RuntimeError('Checkpoint not committed')
    print('Bootstrap complete. Run master once without bootstrap_id to catch up before enabling trigger.')
