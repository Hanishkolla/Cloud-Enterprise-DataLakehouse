from scripts.benchmark_csv import aggregate
from scripts.verify_release import run
from decimal import Decimal
import sys

def test_currency_and_cancelled(tmp_path):
    p=tmp_path/'orders.csv'; p.write_text('currency,order_timestamp,order_status,order_amount\nINR,2026-01-01,DELIVERED,10.10\nUSD,2026-01-01,DELIVERED,2.20\nINR,2026-01-01,CANCELLED,99\nINR,2026-01-01,DELIVERED,0.20\n')
    n,t=aggregate(p); assert n==4; assert t['INR','2026-01-01']==[2,Decimal('10.30')]; assert t['USD','2026-01-01']==[1,Decimal('2.20')]

def test_failed_command(): assert run([sys.executable,'-c','raise SystemExit(3)'])['exit_code']==3

def test_missing_command(): assert run(['nonexistent-lakehouse-command-123'])['exit_code']==127
