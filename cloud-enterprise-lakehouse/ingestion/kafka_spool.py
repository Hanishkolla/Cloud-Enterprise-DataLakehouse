"""At-least-once Kafka landing with offset-keyed atomic files; invalid JSON is quarantined."""
import json, os, tempfile
from pathlib import Path

def land(root,topic,partition,offset,payload):
    if not topic or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-' for c in topic) or topic in ('.','..'): raise ValueError('invalid topic')
    if type(partition) is not int or type(offset) is not int or partition<0 or offset<0: raise ValueError("Invalid Kafka coordinates")
    try:
        value=json.loads(payload)
        if not isinstance(value,dict): raise ValueError("Expected JSON object")
        folder='events'; record=value
    except (ValueError,UnicodeError,AssertionError):
        folder='dead_letter'; record={'raw_hex':payload.hex()}
    target=Path(root)/folder/topic/str(partition)/f'{offset}.json'; target.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=target.parent)
    try:
        with os.fdopen(fd,'w') as f:
            json.dump(record,f); f.flush(); os.fsync(f.fileno())
        os.replace(tmp,target)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)
    return target

def consume():
    from confluent_kafka import Consumer
    c=Consumer({'bootstrap.servers':os.environ['KAFKA_BOOTSTRAP'],'group.id':'lakehouse-spool','enable.auto.commit':False,'auto.offset.reset':'earliest'})
    c.subscribe([os.environ.get('KAFKA_TOPIC','orders')])
    try:
        while True:
            m=c.poll(1)
            if m is None: continue
            if m.error(): raise RuntimeError(str(m.error()))
            land('data/kafka',m.topic(),m.partition(),m.offset(),m.value() or b''); c.commit(message=m,asynchronous=False)
    finally: c.close()
if __name__=='__main__': consume()
