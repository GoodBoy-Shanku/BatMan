from common import ROOT,sql,execute_file
if __name__=='__main__':
    with sql('SOURCE') as c:
        for path in sorted((ROOT/'sql/source').glob('[0-9][0-9][0-9]_*.sql')):
            print(path.name);execute_file(c,path)
