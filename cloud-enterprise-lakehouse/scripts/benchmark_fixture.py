"""Create a narrow synthetic benchmark fixture, not the business dataset."""
import argparse,csv
from pathlib import Path

def main():
    p=argparse.ArgumentParser(); p.add_argument('--rows',type=int,default=1000000); p.add_argument('--output',default='data/benchmark/orders.csv'); a=p.parse_args(); path=Path(a.output); path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('w',newline='') as f:
        w=csv.writer(f); w.writerow(['currency','order_timestamp','order_status','order_amount'])
        for i in range(a.rows): w.writerow(['INR' if i%2 else 'USD',f'2026-01-{i%28+1:02d}','CANCELLED' if i%10==0 else 'DELIVERED',f'{i%1000}.25'])
if __name__=='__main__': main()
