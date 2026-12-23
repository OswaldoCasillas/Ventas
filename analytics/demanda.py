"""python demanda.py input.json [NASA.json] > resultado.json
Input: sorted rows [ISO Monday, reference, units per flavor...], null if absent.
Requires Python 3.10+ and numpy. Never upload private input/output to GitHub.
"""
import json, sys, urllib.request
from datetime import date, timedelta
import numpy as np

def weather(start, end):
    url = ('https://power.larc.nasa.gov/api/temporal/daily/point?'
           'parameters=T2M_MAX,PRECTOTCORR&community=AG&longitude=-99.12&latitude=19.37'
           f'&start={start:%Y%m%d}&end={end:%Y%m%d}&format=JSON')
    with urllib.request.urlopen(url, timeout=45) as response:
        return json.load(response)

def run(rows, source=None):
    dates = [date.fromisoformat(r[0]) for r in rows]
    assert len(dates)>55 and dates==sorted(set(dates)) and all(d.weekday()==0 for d in dates)
    week = timedelta(days=7)
    dates.append(dates[-1]+week)
    params = (source or weather(dates[0], dates[-1]-week-timedelta(days=1)))['properties']['parameter']
    y = np.array([r[2:] for r in rows],float)
    assert np.nanmin(y)>=0 and np.isfinite(y[-4:]).all()
    def climate(monday):
        keys = [(monday+timedelta(days=i)).strftime('%Y%m%d') for i in range(7)]
        t,r = [[params[k].get(day,-999) for day in keys] for k in ('T2M_MAX','PRECTOTCORR')]
        return [sum(t)/7,sum(r)] if min(t)>-80 and min(r)>=0 else [None,None]
    def features(i):
        # Two-week lag leaves seven days for publication. Never use target weather.
        d=dates[i]
        t,r=climate(d-2*week)
        if t is None:
            return None
        phase=2*np.pi*d.timetuple().tm_yday/365.25
        avg=np.mean(y[i-4:i],axis=0)
        one=np.ones_like(avg)
        sn,cs=np.sin(phase),np.cos(phase)
        return np.column_stack([one,avg,sn*one,cs*one,sn*avg,cs*avg,
                                (t-23)/5*one,np.log1p(r)*one])
    train, target, test = [],[],[]
    for i in range(4,len(dates)):
        x=features(i)
        if x is None:
            if i==len(y):
                raise ValueError('NASA weather missing for forecast. Retain last verified model.')
            continue
        if i>=52:
            X,Y=np.vstack(train),np.concatenate(target)
            preds=[x[:,1]]
            for p in (2,6,8):
                beta=np.linalg.lstsq(X[:,:p],Y,rcond=None)[0]
                preds.append(np.maximum(0,x[:,:p]@beta))
            if i==len(y):
                break
            ok=np.isfinite(x[:,1]+y[i])
            test.append([dates[i].isoformat(),int(ok.sum()),*[float(abs(z[ok]-y[i,ok]).sum()) for z in preds]])
        ok=np.isfinite(x[:,1]+y[i])
        train.append(x[ok])
        target.append(y[i,ok])
    a=np.array([r[1:] for r in test])
    mae=a[:,1:].sum(axis=0)/a[:,0].sum()
    return dict(week=str(dates[-1]),climate=climate(dates[-1]-2*week),
                history=[climate(d) for d in dates[:-1]],test=test,mae=mae.tolist(),
                forecast=[p.tolist() for p in preds],weather_coefficients=beta.tolist())

if __name__=='__main__':
    with open(sys.argv[1]) as f:
        rows=json.load(f)
    cache=None
    if len(sys.argv)>2:
        with open(sys.argv[2]) as f:
            cache=json.load(f)
    print(json.dumps(run(rows,cache),allow_nan=False))
