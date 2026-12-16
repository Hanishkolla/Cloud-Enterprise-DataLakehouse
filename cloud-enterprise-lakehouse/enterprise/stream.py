"""Bounded Kafka snapshot ingestion with disk-backed deduplication."""
import csv, json, os, time, uuid, sqlite3, tempfile
from pathlib import Path
from contextlib import closing


def materialize(records, target, fields, expected):
    if expected < 0 or not fields or 'order_id' not in fields or len(set(fields)) != len(fields):
        raise ValueError('Invalid snapshot contract')
    target = Path(target)
    with tempfile.TemporaryDirectory(dir=target.parent) as folder:
        tmp = Path(folder)/'snapshot.csv'
        with closing(sqlite3.connect(Path(folder)/'seen.db')) as db, tmp.open('w', newline='', encoding='utf-8') as f:
            db.execute('CREATE TABLE seen(id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
            w = csv.DictWriter(f, fieldnames=fields); w.writeheader(); count=0
            for row in records:
                if not isinstance(row, dict) or set(row)!=set(fields) or not row.get('order_id') or any(not isinstance(v,str) for v in row.values()):
                    raise ValueError('Invalid order contract')
                key=row['order_id']; payload=json.dumps(row,sort_keys=True,separators=(',',':'))
                cur=db.execute('INSERT OR IGNORE INTO seen VALUES (?,?)',(key,payload))
                if cur.rowcount:
                    count+=1; w.writerow(row)
                    if count>expected: raise ValueError('Excess snapshot records')
                elif db.execute('SELECT payload FROM seen WHERE id=?',(key,)).fetchone()[0]!=payload:
                    raise ValueError('Conflicting duplicate order')
            if count!=expected: raise ValueError('Incomplete snapshot')
        os.replace(tmp,target)


def run(source):
    from confluent_kafka import Producer, Consumer
    from confluent_kafka.admin import AdminClient, NewTopic
    source=Path(source); topic='orders-'+uuid.uuid4().hex
    conf={'bootstrap.servers':os.environ['KAFKA_BOOTSTRAP']}
    admin=AdminClient(conf)
    admin.create_topics([NewTopic(topic,1,1)], request_timeout=60)[topic].result(timeout=65)
    try:
        p=Producer({**conf,'enable.idempotence':True,'message.timeout.ms':60000}); errors=[]; count=0
        deadline=time.monotonic()+600
        with source.open(newline='',encoding='utf-8') as f:
            r=csv.DictReader(f); fields=r.fieldnames
            for row in r:
                while True:
                    if time.monotonic()>deadline or errors: raise RuntimeError('Kafka producer failed or timed out')
                    try:
                        p.produce(topic,json.dumps(row).encode(),on_delivery=lambda err,msg: errors.append(str(err)) if err and not errors else None); break
                    except BufferError: p.poll(0.5)
                p.poll(0); count+=1
        if p.flush(60) or errors: raise RuntimeError('Kafka delivery failed')
        c=Consumer({**conf,'group.id':topic,'auto.offset.reset':'earliest','enable.auto.commit':False}); c.subscribe([topic]); deadline=time.monotonic()+600
        def records():
            received=0
            while received<count and time.monotonic()<deadline:
                m=c.poll(1)
                if m is None: continue
                if m.error(): raise RuntimeError(str(m.error()))
                received+=1; yield json.loads(m.value())
        try:
            materialize(records(),source,fields,count)
            if count: c.commit(asynchronous=False)
        finally: c.close()
    finally:
        try: admin.delete_topics([topic], request_timeout=30)[topic].result(timeout=35)
        except Exception as exc:
            import warnings
            warnings.warn(f'Kafka temporary topic cleanup failed: {exc}')

if __name__=='__main__':
    import sys
    run(sys.argv[1])
