"""Bounded Pub/Sub ingestion demo with durable SQLite event-id deduplication."""
import argparse
import json
import sqlite3
from pathlib import Path
from hashlib import sha256
from contextlib import closing


def canonical_event(event):
    if not isinstance(event,dict) or set(event)!={'event_id','order_id','payload'} or not isinstance(event['event_id'],str) or not event['event_id'] or not isinstance(event['order_id'],str) or not event['order_id'] or not isinstance(event['payload'],dict):
        raise ValueError('Invalid event envelope')
    if len(event['event_id'])>256 or len(event['order_id'])>512:
        raise ValueError('Event identity too long')
    return json.dumps(event,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def publish(client,topic,path):
    sent=0
    with Path(path).open(encoding='utf-8') as source:
        for line in source:
            if not line.strip(): continue
            event=json.loads(line)
            payload=canonical_event(event)
            client.publish(topic,payload,event_id=event['event_id']).result(timeout=30)
            sent+=1
    return sent


def land(database, messages):
    """Atomically land a batch. Return ack IDs only after commit."""
    database=Path(database)
    database.parent.mkdir(parents=True,exist_ok=True)
    ack_ids=[]; inserted=0
    with closing(sqlite3.connect(database,timeout=10)) as conn:
        with conn:
            conn.execute('CREATE TABLE IF NOT EXISTS events(event_id TEXT PRIMARY KEY,order_id TEXT NOT NULL,payload TEXT NOT NULL,sha256 TEXT NOT NULL)')
            for received in messages:
                message=received.message
                event=json.loads(message.data)
                data=canonical_event(event)
                if message.attributes.get('event_id')!=event['event_id']:
                    raise ValueError('Event attribute does not match payload')
                digest=sha256(data).hexdigest()
                previous=conn.execute('SELECT sha256 FROM events WHERE event_id=?',(event['event_id'],)).fetchone()
                if previous:
                    if previous[0]!=digest: raise ValueError('Conflicting event with identical ID; not acknowledged')
                else:
                    conn.execute('INSERT INTO events VALUES (?,?,?,?)',(event['event_id'],event['order_id'],data.decode(),digest))
                    inserted+=1
                ack_ids.append(received.ack_id)
    return ack_ids,inserted


def pull_once(client,subscription,database,max_messages=100):
    if not 1<=max_messages<=500: raise ValueError('max_messages must be between 1 and 500')
    from google.api_core.exceptions import DeadlineExceeded
    try:
        response=client.pull(request={'subscription':subscription,'max_messages':max_messages},timeout=25)
    except DeadlineExceeded:
        return {'received':0,'inserted':0}
    acks,inserted=land(database,response.received_messages)
    if acks:
        client.acknowledge(request={'subscription':subscription,'ack_ids':acks},timeout=15)
    return {'received':len(acks),'inserted':inserted}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['publish','pull'])
    p.add_argument('--project',required=True)
    p.add_argument('--name',required=True,help='Existing topic or subscription ID')
    p.add_argument('--file');p.add_argument('--database',default='data/pubsub/events.sqlite')
    p.add_argument('--confirm-cloud',action='store_true')
    a=p.parse_args()
    if not a.confirm_cloud:p.error('Explicit Pub/Sub requests consent required')
    from google.cloud import pubsub_v1
    if a.action=='publish':
        if not a.file:p.error('--file required')
        client=pubsub_v1.PublisherClient()
        print(json.dumps({'published':publish(client,client.topic_path(a.project,a.name),a.file)}))
    else:
        with pubsub_v1.SubscriberClient() as client:
            print(json.dumps(pull_once(client,client.subscription_path(a.project,a.name),a.database)))
