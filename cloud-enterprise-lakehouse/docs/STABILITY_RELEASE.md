# Stability release

The original Delta/Spark/PostgreSQL stack is preserved. An explicitly opt-in SQLite demo provides real generated data, transactional loading, five SQL reports, five allowlisted question types and token-protected FastAPI endpoints without Docker, Node or PyArrow. It is not a replacement for the distributed lakehouse. The browser page is plain HTML/JS, not the React build. All data is synthetic.

## Windows quick start (from repository root)

```powershell
py -3.12 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-demo.txt
.venv\Scripts\python.exe -m scripts.start_demo
```

Open http://127.0.0.1:8000/demo and paste the token printed in the terminal. Stop with Ctrl+C. Each launch regenerates 10,000 orders. Do not expose this demo publicly. No external service is required after installing dependencies.

## Verification

30 portfolio tests passed in 4.51 seconds in the build environment. Generated and loaded 10,000 orders. API tests cover all five reports, five question types, unauthorized access, exact revenue reconciliation, atomic rebuild and failure preservation. Python compilation and standalone JavaScript syntax check passed. Browser interaction and Windows execution were not tested.

Full suite remains blocked by PyArrow; pip index returned no available versions. npm offline install failed because React is not cached. Docker is absent. Existing dependency pins were preserved rather than claiming untested compatibility. Spark, dbt, PostgreSQL, Kafka, Airflow, Power BI Desktop and cloud deployment are not verified. The SQLite mode does not implement these technologies, full ML, or LLM functionality. Do not claim otherwise on a resume.
