"""One-time provisioning or coordinated rotation. Run after SQL migrations; never in PR or routine CI."""
import argparse, secrets
from common import env, az, sql

def configure(which,user,secret,grants,rotate):
    vault=env('KEY_VAULT_NAME')
    with sql(which) as c:
        cur=c.cursor()
        exists=cur.execute('SELECT COUNT(*) FROM sys.database_principals WHERE name=?',user).fetchval()
        if exists and not rotate:
            # Existing user must already have matching vault secret; don't overwrite blindly.
            az('keyvault','secret','show','--vault-name',vault,'--name',secret)
        else:
            # SQL login password is generated in memory. No value is printed. CLI child process
            # receives the secret through a protected temporary file instead of command-line text.
            import tempfile, os
            password=secrets.token_urlsafe(36)+'aA1!'
            verb='ALTER' if exists else 'CREATE'
            cur.execute(f"{verb} USER [{user}] WITH PASSWORD = '{password}'")
            try:
                with tempfile.NamedTemporaryFile(mode='w',delete=False) as f:
                    os.chmod(f.name,0o600);f.write(password);path=f.name
                az('keyvault','secret','set','--vault-name',vault,'--name',secret,'--file',path,'--encoding','utf-8')
            finally:
                if 'path' in locals(): os.unlink(path)
            # Cross-service rotation cannot be atomic. If vault write fails, keep workloads stopped
            # and rerun --rotate; never resume until PL_HEALTH passes.
        for g in grants: cur.execute(g+f' TO [{user}]')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--rotate',action='store_true');p.add_argument('--confirm',action='store_true',required=True);a=p.parse_args()
    configure('SOURCE','adf_retail_source','retail-source-password',['GRANT EXECUTE ON OBJECT::etl.usp_begin_batch','GRANT EXECUTE ON OBJECT::etl.usp_extract','GRANT EXECUTE ON OBJECT::etl.usp_commit_batch','GRANT EXECUTE ON OBJECT::etl.usp_health'],a.rotate)
    print('Runtime user and vault reference configured; validate with PL_HEALTH.')
