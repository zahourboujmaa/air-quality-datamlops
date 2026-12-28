"""Collecte en lecture seule pour KAN-23/24. Python 3.10+, bibliothèque standard."""
import argparse, csv, datetime as dt, json, math, os, statistics, subprocess, time, urllib.request, urllib.parse
from collections import defaultdict
from pathlib import Path

UTC=dt.timezone.utc
def utc(v):
    if not v: return None
    try:
        x=dt.datetime.fromisoformat(str(v).replace("Z","+00:00"))
        return x.astimezone(UTC) if x.tzinfo else x.replace(tzinfo=UTC)
    except (ValueError, TypeError): return None

def num(v):
    try:
        n=float(v); return n if math.isfinite(n) else None
    except (TypeError, ValueError): return None

def key(row, field):
    return (str(row.get("sensor_id","")).strip(),utc(row.get(field)))

def get(base,path,params=None,headers=None):
    url=base.rstrip("/") + path
    if params: url += "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(urllib.request.Request(url,headers=headers or {}),timeout=15) as r:
        return json.load(r)

def q95(vals):
    if not vals: return None
    a=sorted(vals); i=.95*(len(a)-1); lo=math.floor(i); hi=math.ceil(i)
    return a[lo]+(a[hi]-a[lo])*(i-lo)

def metrics(rows, now, field='timestamp'):
    valid=[num(r.get('latency_ms')) for r in rows]
    valid=[x for x in valid if x is not None and x>=0]
    dates=[utc(r.get(field)) for r in rows]; dates=[x for x in dates if x]
    seen=set(); dup=0
    for row in rows:
        k=key(row,field)
        if k[0] and k[1]:
            dup += k in seen; seen.add(k)
    return {'n':len(rows),'latences_valides':len(valid),'moyenne_ms':statistics.mean(valid) if valid else None,
            'p95_ms':q95(valid),'couverture_pct':100*len(valid)/len(rows) if rows else None,
            'fraicheur_s':(now-max(dates)).total_seconds() if dates else None,'doublons_cles_valides':dup}

def quality(rows):
    flags=[]
    for r in rows:
        flags.append([bool(r.get('sensor_id')),utc(r.get('timestamp')) is not None,
                      num(r.get('pm2_5')) is not None,num(r.get('pm10')) is not None,
                      isinstance(r.get('is_anomaly'),bool)])
    return {'champs_complets_pct':100*sum(sum(f) for f in flags)/(5*len(flags)) if flags else None,
            'mesures_completes_pct':100*sum(all(f) for f in flags)/len(flags) if flags else None}

def csvout(path,rows):
    if not rows: return
    fields=list(dict.fromkeys(k for r in rows for k in r))
    with path.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields); w.writeheader(); w.writerows(rows)

def capture(base,out,seconds,days,lag,trace_csv):
    report={'source':base,'debut_utc':dt.datetime.now(UTC).isoformat(),'scope':'Principal simulé ; aucun POST, aucune promotion',
            'erreurs':{},'film_sans_clic':'à enregistrer séparément'}
    def read(path,params=None):
        try: return get(base,path,params)
        except Exception as e: report['erreurs'][path]=type(e).__name__; return None
    initial=read('/trace/events'); seen={r['event_key'] for r in (initial or {}).get('events',[]) if r.get('event_key')}
    latest=(initial or {}).get('events',[]); observed={r['event_key']:r for r in latest if r.get('event_key')}; sequence=[]; end=time.monotonic()+seconds
    while time.monotonic()<end:
        time.sleep(min(3,max(0,end-time.monotonic())))
        data=read('/trace/events')
        if data is None: continue
        latest=data.get('events',[])
        observed.update({r['event_key']:r for r in latest if r.get('event_key')})
        for r in reversed(latest):
            k=r.get('event_key')
            if k and k not in seen:
                seen.add(k); sequence.append(dict(r,collecte_utc=dt.datetime.now(UTC).isoformat()))
                print('Nouveau:',k,'anomalie=',r.get('anomaly'),flush=True)
    csvout(out/'trace_nouveaux.csv',sequence); csvout(out/'trace_api.csv',latest)
    report['trace_nouveaux']=len(sequence)
    normal=next((i for i,r in enumerate(sequence) if r.get('anomaly') is False),None)
    report['mesure_puis_alerte_api']=normal is not None and any(r.get('anomaly') is True for r in sequence[normal+1:])
    now=dt.datetime.now(UTC); report['trace_api']=metrics(latest,now,'observed_utc')
    comparisons=[]
    for r in latest:
        a,b=utc(r.get('observed_utc')),utc(r.get('processed_utc')); lat=num(r.get('latency_ms'))
        calculated=(b-a).total_seconds()*1000 if a and b else None
        comparisons.append(dict(event_key=r.get('event_key'),sensor_id=r.get('sensor_id'),observed_utc=r.get('observed_utc'),processed_utc=r.get('processed_utc'),
         latency_api_ms=lat,latency_calc_ms=calculated,ecart_ms=abs(lat-calculated) if lat is not None and calculated is not None else None))
    csvout(out/'latences_comparaison.csv',comparisons)
    if trace_csv:
        with open(trace_csv,encoding='utf-8-sig',newline='') as f: exported=list(csv.DictReader(f))
        bykey=observed
        matched=[(r,bykey[r['event_key']]) for r in exported if r.get('event_key') in bykey]
        report['csv_trace']={'csv_n':len(exported),'api_n':len(bykey),'intersection_n':len(matched),
         'utc_identique':sum(key(a,'observed_utc')[1] is not None and utc(a.get('processed_utc')) is not None and key(a,'observed_utc')==key(b,'observed_utc') and utc(a.get('processed_utc'))==utc(b.get('processed_utc')) for a,b in matched),
         'csv_metrics_memes_cles':metrics([a for a,b in matched],now,'observed_utc'),'api_metrics_memes_cles':metrics([b for a,b in matched],now,'observed_utc')}
    data=read('/measurements',{'limit':200})
    if data is not None:
        rows=data.get('measurements',[]); csvout(out/'mesures_api.csv',rows)
        report['gouvernance_200']=dict(metrics(rows,now),**quality(rows))
    model=read('/monitoring/kan24/model')
    report['champion']=model
    m=read('/monitoring/kan24',{'days':days,'reference_lag':lag})
    if m is not None:
        pairs=m.get('pairs',[]); d=m.get('eligible_processed'); groups=defaultdict(list)
        for r in pairs:
            a,b=num(r.get('predicted')),num(r.get('observed'))
            if a is not None and b is not None: groups[(r['model_name'],str(r['model_version']))].append(abs(a-b))
        report['ml']={k:m.get(k) for k in ['start','end','reference_start','reference_end','outbox_available','eligible_processed']}
        report['ml'].update(paires=len(pairs),couverture_pct=100*len(pairs)/d if d else None,
          mae_par_modele=[{'modele':k[0],'version':k[1],'n':len(v),'mae':statistics.mean(v)} for k,v in groups.items()])
        drift=[]
        for r in m.get('drift',[]):
            a,b,sd=map(num,[r.get('moyenne_actuelle'),r.get('moyenne_reference'),r.get('ecart_type_reference')])
            score=abs(a-b)/sd if a is not None and b is not None and sd and sd>0 and r.get('n_actuel',0)>=10 and r.get('n_reference',0)>=10 else None
            drift.append(dict(r,score_temoin=score))
        csvout(out/'kan24_paires.csv',pairs); csvout(out/'kan24_derive.csv',drift)
        report['ml']['derive_disponible']=sum(r['score_temoin'] is not None for r in drift)
    return report

def triplets(out):
    sql="""WITH hours AS (SELECT sensor_id,date_trunc('hour',timestamp) h FROM air_quality_measurements
    WHERE timestamp < date_trunc('hour',CURRENT_TIMESTAMP AT TIME ZONE 'UTC') AND pm2_5 >= 0 AND pm2_5 < 'Infinity'::float8
    AND pm10 >= 0 AND pm10 < 'Infinity'::float8 GROUP BY 1,2), triplets AS
    (SELECT b.sensor_id,b.h FROM hours b JOIN hours a ON a.sensor_id=b.sensor_id AND a.h=b.h-interval '1 hour'
    JOIN hours c ON c.sensor_id=b.sensor_id AND c.h=b.h+interval '1 hour')
    SELECT COALESCE(sensor_id,'TOTAL_DISTINCT') AS sensor_id,count(DISTINCT h) AS heures_sources FROM triplets GROUP BY GROUPING SETS ((sensor_id),()) ORDER BY sensor_id;"""
    # Only SELECT in a read-only transaction, no password printed. Container env is not exported.
    cmd=['docker','compose','exec','-T','postgres','sh','-c',
         'psql -X -q -v ON_ERROR_STOP=1 --csv -U "$POSTGRES_USER" -d "${POSTGRES_DB:-$POSTGRES_USER}"']
    try:
        x=subprocess.run(cmd,input="BEGIN READ ONLY; SET LOCAL timezone='UTC'; "+sql+" COMMIT;\n",
                         text=True,capture_output=True,timeout=30,check=True)
        (out/'triplets_kan16.csv').write_text(x.stdout,encoding='utf-8')
        return 'Voir triplets_kan16.csv ; décompte par capteur et total des heures distinctes.'
    except Exception as e: return 'Indisponible : '+type(e).__name__

def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--api',default='http://127.0.0.1:18001')
    p.add_argument('--seconds',type=int,default=90); p.add_argument('--days',type=int,default=1); p.add_argument('--lag',type=int,default=17)
    p.add_argument('--trace-csv',type=Path); p.add_argument('--triplets',action='store_true')
    a=p.parse_args()
    if not 0<=a.seconds<=600 or not 1<=a.days<=7 or not a.days<=a.lag<=90: p.error('Fenêtre invalide')
    out=Path('preuves_recette_v3')/dt.datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ'); out.mkdir(parents=True,exist_ok=False)
    report=capture(a.api,out,a.seconds,a.days,a.lag,a.trace_csv)
    if a.triplets: report['triplets']=triplets(out)
    report['fin_utc']=dt.datetime.now(UTC).isoformat()
    (out/'rapport.json').write_text(json.dumps(report,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
    print(json.dumps(report,ensure_ascii=False,indent=2)); print('Preuves :',out)
    print('N/D = valeur null ; preuve de rafraîchissement Streamlit et Airflow à joindre séparément.')
if __name__=='__main__': main()
