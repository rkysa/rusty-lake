#!/usr/bin/env python3
"""Explicit live IN/LIKE regression: SQL three-valued and pattern semantics.

UUID fixtures only; no restarts, embedding calls or existing table changes.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import time
import urllib.request
import uuid

import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--flight', default='grpc://127.0.0.1:50060')
p.add_argument('--scheduler', default='http://127.0.0.1:51050')
p.add_argument('--evidence', type=Path, required=True)
p.add_argument('--executor-log', type=Path, action='append', required=True)
p.add_argument('--allow-known-like-limitation', action='store_true',
               help='Record custom ESCAPE rejection as an expected pinned-DataFusion limitation')
a = p.parse_args()
a.evidence.mkdir(parents=True, exist_ok=True)
prefix = 'predicate_' + uuid.uuid4().hex[:12]
T, S = prefix+'_text', prefix+'_set'
texts = ['database', 'Database', 'rust database engine', 'data_base', 'data%base',
         'data!base', '', None, 'db', 'dB', 'abc', 'ab', 'a_b', 'a%b',
         'a!b', "O'Reilly database", 'line\nbreak', 'café', 'CAFÉ', '100% real']
rows = [(i, text, i % 5, None if i % 7 == 0 else i % 9)
        for i, text in enumerate(texts*120)]
checks = []


def save(name, data):
    (a.evidence/name).write_text(json.dumps(data, indent=2, ensure_ascii=False))


def jobs():
    with urllib.request.urlopen(a.scheduler+'/api/jobs', timeout=15) as r:
        return json.load(r)


def lit(value):
    return 'NULL' if value is None else "'"+value.replace("'", "''")+"'" if isinstance(value,str) else str(value)


def membership(value, values, negate=False):
    if value is None:
        result = None
    elif value in [x for x in values if x is not None]:
        result = True
    else:
        result = None if None in values else False
    return None if result is None else (not result if negate else result)


def like(value, pattern, escape=None, insensitive=False):
    if value is None or pattern is None:
        return None
    pieces=[]
    i=0
    while i<len(pattern):
        c=pattern[i]
        if escape and c==escape:
            i+=1
            assert i<len(pattern)
            pieces.append(re.escape(pattern[i]))
        elif c=='%':
            pieces.append('.*')
        elif c=='_':
            pieces.append('.')
        else:
            pieces.append(re.escape(c))
        i+=1
    return re.fullmatch(''.join(pieces), value,
                        re.DOTALL | (re.IGNORECASE if insensitive else 0)) is not None


with db.connect(a.flight,autocommit=True) as conn:
    def query(sql):
        with conn.cursor() as c:
            c.execute(sql)
            table=c.fetch_arrow_table()
            return [tuple(r.values()) for r in table.to_pylist()],str(table.schema)

    def update(sql):
        with conn.cursor() as c:
            c.adbc_prepare(sql)
            result=c.adbc_statement.execute_update()
        with (a.evidence/'updates.jsonl').open('a')as f:
            f.write(json.dumps({'sql':sql,'affected_rows':result})+'\n')
        return result

    def check(label,sql,expected):
        prior={j['job_id']for j in jobs()}
        record={'check':label,'sql':sql,'expected':expected}
        checks.append(record)
        try:
            actual,schema=query(sql)
            record.update(actual=actual,schema=schema)
            if actual!=expected:
                raise RuntimeError(label, 'actual count', len(actual), 'expected count', len(expected), 'actual sample',actual[:10], 'expected sample',expected[:10])
            submitted=[j for j in jobs()if j['job_id']not in prior]
            if not submitted or any(j['status']!='Completed'for j in submitted):
                raise RuntimeError(submitted)
            record.update(passed=True,jobs=submitted)
            print('PASS:',label,flush=True)
        except Exception as error:
            known = (a.allow_known_like_limitation and label in {
                'LIKE escaped underscore', 'LIKE escaped percent', 'LIKE escaped escape character'
            } and 'LIKE does not support escape_char other than the backslash' in str(error))
            record.update(passed=known,expected_upstream_limitation=known,error=str(error))
            print('EXPECTED LIMITATION:' if known else 'FAIL:',label,str(error),flush=True)
        finally:
            save('checks.json',checks)

    def select(label,predicate,fn):
        check(label,f'SELECT id FROM {T} WHERE {predicate} ORDER BY id',
              [(r[0],)for r in rows if fn(r) is True])

    baseline,_=query('SELECT * FROM system.tables ORDER BY table_schema,table_name')
    save('tables-before.json',baseline)
    save('fixture.json',{'tables':[T,S],'rows':len(rows),'text_cases':texts})
    try:
        update(f'CREATE TABLE {T} (id BIGINT,body VARCHAR,bucket BIGINT,code BIGINT)')
        update(f'CREATE TABLE {S} (code BIGINT,label VARCHAR)')
        for start in range(0,len(rows),400):
            batch=rows[start:start+400]
            assert update(f'INSERT INTO {T} VALUES '+','.join('('+','.join(map(lit,r))+')'for r in batch))==len(batch)
        update(f"INSERT INTO {S} VALUES(1,'one'),(3,'three'),(3,'duplicate'),(NULL,'null')")
        select('literal IN with duplicate candidates','code IN(1,3,3)',lambda r:membership(r[3],[1,3,3]))
        select('literal NOT IN without NULL','code NOT IN(1,3)',lambda r:membership(r[3],[1,3],True))
        select('IN including NULL','code IN(1,3,NULL)',lambda r:membership(r[3],[1,3,None]))
        select('NOT IN including NULL matches no nonmember','code NOT IN(1,3,NULL)',lambda r:membership(r[3],[1,3,None],True))
        select('string IN and apostrophe',"body IN('database','O''Reilly database')",lambda r:membership(r[1],['database',"O'Reilly database"]))
        select('IN subquery duplicate and NULL rows',f'code IN(SELECT code FROM {S})',lambda r:membership(r[3],[1,3,3,None]))
        select('NOT IN subquery with NULL',f'code NOT IN(SELECT code FROM {S})',lambda r:membership(r[3],[1,3,3,None],True))
        select('NOT IN subquery removes NULL explicitly',f'code NOT IN(SELECT code FROM {S} WHERE code IS NOT NULL)',lambda r:membership(r[3],[1,3,3],True))
        # Empty SQL subquery yields FALSE for IN and TRUE for NOT IN even for a NULL lhs.
        select('IN empty subquery',f'code IN(SELECT code FROM {S} WHERE code<0)',lambda r:False)
        select('NOT IN empty subquery includes NULL lhs',f'code NOT IN(SELECT code FROM {S} WHERE code<0)',lambda r:True)
        check('projected IN and NOT IN preserve unknown',f'SELECT id,code IN(1,3,NULL) AS yes,code NOT IN(1,3,NULL) AS no FROM {T} WHERE id<20 ORDER BY id',
              [(r[0],membership(r[3],[1,3,None]),membership(r[3],[1,3,None],True))for r in rows[:20]])
        select('LIKE exact case-sensitive','body LIKE \'database\'',lambda r:like(r[1],'database'))
        select('LIKE prefix','body LIKE \'data%\'',lambda r:like(r[1],'data%'))
        select('LIKE suffix','body LIKE \'%base\'',lambda r:like(r[1],'%base'))
        select('LIKE substring','body LIKE \'%database%\'',lambda r:like(r[1],'%database%'))
        select('LIKE underscore is exactly one character',"body LIKE 'a_b'",lambda r:like(r[1],'a_b'))
        select('LIKE empty string',"body LIKE ''",lambda r:like(r[1],''))
        select('LIKE percent includes empty but excludes NULL',"body LIKE '%'",lambda r:like(r[1],'%'))
        select('NOT LIKE excludes NULL',"body NOT LIKE '%database%'",lambda r:None if r[1]is None else not like(r[1],'%database%'))
        select('ILIKE mixed-case substring',"body ILIKE '%DATABASE%'",lambda r:like(r[1],'%DATABASE%',insensitive=True))
        select('NOT ILIKE',"body NOT ILIKE '%DATABASE%'",lambda r:None if r[1]is None else not like(r[1],'%DATABASE%',insensitive=True))
        select('LIKE escaped underscore',"body LIKE 'data!_base' ESCAPE '!'",lambda r:like(r[1],'data!_base','!'))
        select('LIKE escaped percent',"body LIKE 'data!%base' ESCAPE '!'",lambda r:like(r[1],'data!%base','!'))
        select('LIKE escaped escape character',"body LIKE 'data!!base' ESCAPE '!'",lambda r:like(r[1],'data!!base','!'))
        select('LIKE apostrophe',"body LIKE 'O''Reilly%'",lambda r:like(r[1],"O'Reilly%"))
        select('LIKE percent spans newline',"body LIKE 'line%break'",lambda r:like(r[1],'line%break'))
        select('LIKE Unicode literal',"body LIKE 'caf_'",lambda r:like(r[1],'caf_'))
        select('ILIKE Unicode case',"body ILIKE 'café'",lambda r:like(r[1],'café',insensitive=True))
        check('NULL pattern and NULL input projected',f'SELECT id,body LIKE CAST(NULL AS VARCHAR),body ILIKE CAST(NULL AS VARCHAR) FROM {T} WHERE id<20 ORDER BY id',
              [(r[0],None,None)for r in rows[:20]])
        select('combined IN LIKE OR and NULL predicate',"bucket IN(1,2) AND (body ILIKE '%database%' OR body IS NULL)",lambda r:r[2]in[1,2]and(r[1]is None or like(r[1],'%database%',insensitive=True)))
        grouped=[]
        for bucket in range(5):
            found=[r for r in rows if r[2]==bucket and membership(r[3],[1,3,None])is True and like(r[1],'%a%')is True]
            if found:
                grouped.append((bucket,len(found),sum(r[0]for r in found)))
        check('IN subquery LIKE GROUP BY HAVING',f"SELECT bucket,COUNT(*),SUM(id) FROM {T} WHERE code IN(SELECT code FROM {S}) AND body LIKE '%a%' GROUP BY bucket HAVING COUNT(*)>0 ORDER BY bucket",grouped)
        check('JOIN LIKE and IN filter',f"SELECT s.label,COUNT(*) FROM {T} t JOIN {S} s ON t.code=s.code WHERE t.bucket IN(1,2,3) AND t.body ILIKE '%database%' GROUP BY s.label ORDER BY s.label",
              [(label,sum(r[3]==code and r[2]in[1,2,3] and like(r[1],'%database%',insensitive=True)is True for r in rows))for code,label in[(3,'duplicate'),(1,'one'),(3,'three')]])
        doomed=[r for r in rows if membership(r[3],[1,3])is True and like(r[1],'%database%',insensitive=True)is True]
        assert update(f"DELETE FROM {T} WHERE code IN(1,3) AND body ILIKE '%database%'")==len(doomed)
        ids={r[0]for r in doomed}
        rows=[r for r in rows if r[0]not in ids]
        select('fresh LIKE after DELETE',"body ILIKE '%database%'",lambda r:like(r[1],'%database%',insensitive=True))
        select('fresh IN after DELETE','code IN(1,3)',lambda r:membership(r[3],[1,3]))
    finally:
        update(f'DROP TABLE IF EXISTS {T}')
        update(f'DROP TABLE IF EXISTS {S}')
        restored,_=query('SELECT * FROM system.tables ORDER BY table_schema,table_name')
        save('tables-after.json',restored)
        assert restored==baseline,'Existing registered catalog changed'
        pending,_=query("SELECT COUNT(*) FROM system.write_operations WHERE state='pending'")
        assert pending==[(0,)],pending

records=[]
for attempt in range(20):
    records=[]
    for path in a.executor_log:
        for line in path.read_text().splitlines():
            if 'LANCE_SCAN 'in line and prefix in line:
                records.append(json.loads(line.split('LANCE_SCAN ',1)[1]))
    if len({r['pid']for r in records})>=2:
        break
    time.sleep(0.1)
assert len({r['pid']for r in records})>=2,'Expected scans on both workers'
save('worker-scans.json',records)
failed=[r['check'] for r in checks if not r.get('passed')]
limitations=[r['check'] for r in checks if r.get('expected_upstream_limitation')]
save('summary.json',{'passed':not failed,'failed_checks':failed,'expected_upstream_limitations':limitations,'checks':len(checks),'initial_rows':2400,'final_fixture_rows':len(rows),
                     'worker_pids':sorted({r['pid']for r in records}),'fixtures_dropped':True,'pending':0,
                     'source_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()})
print(f'RESULT: {len(checks)-len(failed)-len(limitations)} passed, {len(limitations)} expected upstream limitations, {len(failed)} failed; fixtures dropped; zero pending')
assert not failed, failed
