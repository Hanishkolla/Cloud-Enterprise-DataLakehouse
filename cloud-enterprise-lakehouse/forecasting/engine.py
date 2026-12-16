"""Daily revenue baseline comparison and historical anomaly flags, separately by currency."""
import json, os
from pathlib import Path
import pandas as pd
from sklearn.ensemble import IsolationForest

def analyze(frame):
    reports=[]
    for currency,group in frame.groupby('currency'):
        s=group.assign(day=pd.to_datetime(group.day)).groupby('day').revenue.sum().sort_index().asfreq('D',fill_value=0).astype(float)
        if len(s)<28: continue
        split=len(s)-max(7,len(s)//5); train=s.iloc[:split]; test=s.iloc[split:]
        mean=float(train.mean()); weekly=[float(train.iloc[-7+i%7]) for i in range(len(test))]
        mae_mean=float((test-mean).abs().mean()); mae_week=float((test-weekly).abs().mean())
        use_week=mae_week<mae_mean
        model=IsolationForest(random_state=42,contamination=.05).fit(train.to_numpy().reshape(-1,1))
        flags=model.predict(test.to_numpy().reshape(-1,1))
        reports.append({'currency':currency,'train_days':len(train),'test_days':len(test),'mean_mae':mae_mean,'weekly_mae':mae_week,'selected_baseline':'weekly' if use_week else 'mean','forecast':[{'day':str((s.index[-1]+pd.Timedelta(days=i+1)).date()),'revenue':float(s.iloc[-7+i%7] if use_week else s.mean())} for i in range(7)],'holdout_anomalies':[str(d.date()) for d,f in zip(test.index,flags) if f==-1]})
    return reports

def run():
    import psycopg
    with psycopg.connect(os.environ['WAREHOUSE_DSN'], connect_timeout=5) as conn,conn.cursor() as cur:
        cur.execute("SELECT CAST(order_timestamp AT TIME ZONE 'UTC' AS date),currency,sum(net_amount) FROM gold.fact_orders WHERE NOT is_cancelled GROUP BY 1,2"); frame=pd.DataFrame(cur.fetchall(),columns=['day','currency','revenue'])
    result=analyze(frame); path=Path('data/analytics/forecast.json'); path.parent.mkdir(parents=True,exist_ok=True); path.write_text(json.dumps(result,indent=2)); return result
if __name__=='__main__': print(json.dumps(run(),indent=2))
