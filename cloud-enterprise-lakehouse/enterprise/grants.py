import os
from pathlib import Path

def main():
    import psycopg
    from psycopg import sql
    with psycopg.connect(os.environ['WAREHOUSE_DSN'], connect_timeout=10) as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname='portfolio_reader'")
        action='ALTER' if cur.fetchone() else 'CREATE'
        cur.execute(sql.SQL(action+' ROLE portfolio_reader LOGIN PASSWORD {}').format(sql.Literal(os.environ['READER_PASSWORD'])))
        cur.execute(Path('infrastructure/readonly.sql').read_text())
        cur.execute("GRANT USAGE ON SCHEMA analytics TO portfolio_reader; GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO portfolio_reader")
if __name__=='__main__': main()
