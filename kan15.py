"""Historique synthétique UTC. Python 3.12 et Docker Desktop sous WSL."""
import random
import shutil
import subprocess
import argparse
from datetime import datetime, timedelta

DB = 'air_quality_kan15_test'
START = datetime(2026,12,1)
SENSORS = [('CAP_001',30.4278,-9.5981),('CAP_002',33.5731,-7.5898),('CAP_003',34.0209,-6.8416)]
TABLE = 'public.air_quality_measurements'
MARK = 'KAN15_SIM_V1'
FIELDS = 'sensor_id,timestamp,lat,lon,pm2_5,pm10,no2,o3,temperature,humidity,is_anomaly'


def generate():
    rng = random.Random(15)
    for i,(sensor,lat,lon) in enumerate(SENSORS):
        state = 0
        for h in range(168):
            hour = h % 24
            rush = 7 <= hour <= 9 or 17 <= hour <= 19
            state = .75*state + rng.uniform(-3,3)
            for m in range(0,60,5):
                t = START + timedelta(hours=h,minutes=m)
                spike = 70 if rng.random() < .02 else 0
                pm = round(max(2,15+3*i+12*rush+state+spike+rng.uniform(-2,2)),2)
                dust = round(pm*1.35+rng.uniform(4,12),2)
                yield (sensor,t.isoformat(' '),lat,lon,pm,dust,
                       round(15+20*rush+rng.uniform(0,12),2),round(rng.uniform(30,90),2),
                       round(16+max(0,10-abs(hour-14))+rng.random(),1),rng.randint(40,85),
                       pm>75 or dust>150)


def check(rows):
    expected = {(s,(START+timedelta(minutes=5*k)).isoformat(' '))
                for s,_,_ in SENSORS for k in range(2016)}
    if len(rows)!=6048 or {r[:2] for r in rows}!=expected:
        raise ValueError('Série incomplète ou dupliquée')


def psql(db, sql):
    if db not in ('postgres',DB):
        raise ValueError('Base non autorisée')
    exe = shutil.which('docker.exe')
    if not exe:
        raise SystemExit('docker.exe introuvable dans WSL. Vérifier Docker Desktop.')
    cmd = [exe,'--context','desktop-linux','exec','-i','postgres_air',
           'psql','-X','-qAt','-v','ON_ERROR_STOP=1','-U','admin','-d',db]
    return subprocess.run(cmd,input=sql.encode(),stdout=subprocess.PIPE,
                          check=True,timeout=90).stdout.decode().strip()


def load(rows):
    check(rows)
    if not psql('postgres',f"SELECT 1 FROM pg_database WHERE datname='{DB}';"):
        psql('postgres',f'CREATE DATABASE {DB};')
    state = psql(DB,f"""SELECT CASE WHEN to_regclass('{TABLE}') IS NULL THEN 'empty'
      ELSE coalesce(obj_description(to_regclass('{TABLE}'),'pg_class'),'unknown') END;""")
    if state not in ('empty',MARK):
        raise RuntimeError('Table existante non reconnue. Import annulé.')
    sql = "BEGIN; SET LOCAL lock_timeout='5s'; SET LOCAL TIME ZONE 'UTC';"
    if state == 'empty':
        sql += f"""
        CREATE TABLE {TABLE} (
          id serial PRIMARY KEY,sensor_id varchar(20) NOT NULL,timestamp timestamp NOT NULL,
          lat float8,lon float8,pm2_5 float8 NOT NULL,pm10 float8 NOT NULL,no2 float8,
          o3 float8,temperature float8,humidity integer,is_anomaly boolean,
          predicted_pm25_h1 float8, UNIQUE(sensor_id,timestamp));
        COMMENT ON TABLE {TABLE} IS '{MARK}';"""
    data = '\n'.join(','.join(map(str,r)) for r in rows)
    sql += f"""
    LOCK TABLE {TABLE} IN SHARE ROW EXCLUSIVE MODE;
    CREATE TEMP TABLE src AS SELECT {FIELDS} FROM {TABLE} WITH NO DATA;
    COPY src FROM STDIN WITH (FORMAT csv);
{data}
\\.
"""
    for i in (1,2):
        sql += f"""
        WITH added AS (
          INSERT INTO {TABLE} ({FIELDS}) SELECT s.* FROM src s
          WHERE NOT EXISTS (SELECT 1 FROM {TABLE} t WHERE t.sensor_id=s.sensor_id AND t.timestamp=s.timestamp)
          RETURNING 1)
        SELECT 'Import {i} | ajouts=' || count(*) FROM added;
        DO $$ BEGIN
          IF (SELECT count(*) FROM {TABLE}) <> 6048 OR EXISTS
             (SELECT * FROM src EXCEPT SELECT {FIELDS} FROM {TABLE})
          THEN RAISE EXCEPTION 'Contenu inattendu, annulation'; END IF;
        END $$;
        SELECT 'Import {i} | total=' || count(*) FROM {TABLE};
"""
    sql += f"""
    WITH h AS (SELECT DISTINCT sensor_id,date_trunc('hour',timestamp) AS t FROM {TABLE})
    SELECT a.sensor_id,count(*),168-count(*),count(b.t) FILTER (WHERE c.t IS NOT NULL)
    FROM h a LEFT JOIN h b ON a.sensor_id=b.sensor_id AND b.t=a.t-interval '1 hour'
    LEFT JOIN h c ON a.sensor_id=c.sensor_id AND c.t=a.t+interval '1 hour'
    GROUP BY a.sensor_id ORDER BY a.sensor_id;
    COMMIT;
    """
    result = psql(DB,sql)
    print(DB,'| capteur, heures, manquantes, exemples H+1')
    print(result)
    if not all(s+'|168|0|166' in result.splitlines() for s,_,_ in SENSORS):
        raise RuntimeError('Contrôle horaire non confirmé')
    print('PASS KAN-15 | 6048 mesures | 498 exemples H+1 | 0 heure manquante')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--import-test',action='store_true')
    args = parser.parse_args()
    series = list(generate())
    check(series)
    print('Simulation locale validée :',len(series),'mesures')
    if args.import_test:
        load(series)
