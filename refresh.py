"""Build into _site. Network access is opt-in; the committed HTML remains untouched."""
from datetime import date,timedelta
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlencode
from concurrent.futures import ThreadPoolExecutor
import re,json,sys,time
ROOT=Path(__file__).resolve().parent
TODAY=date.today(); DAY=timedelta(days=1)
POINTS=[('泰国','宋卡',7,100.5),('泰国','素叻他尼',9,99.25),('泰国','洛坤',8.25,99.75),('泰国','董里',7.5,99.5),('泰国','尖竹汶',12.75,102.25),('泰国','汶干',18.25,103.75),('印尼','南苏门答腊',-3.25,104.25),('印尼','占碑',-1.75,103.25),('印尼','西加里曼丹',0,110.5),('越南','平福',11.75,106.75),('越南','西宁',11.5,106.25),('中国','云南景洪',22,100.75),('中国','海南儋州',19.5,109.5),('马来西亚','吉打',6,100.5),('柬埔寨','磅湛',12,105.5),('印度','喀拉拉',9.5,76.75),('科特迪瓦','苏布雷',5.75,-6.5),('科特迪瓦','阿博伊索',5.5,-3.25)]
BASE='https://www.cpc.ncep.noaa.gov/'
URL=[BASE+'data/indices/wksst9120.for',BASE+'products/analysis_monitoring/enso/roni/',BASE+'products/international/ocean_monitoring/indian/IODMI/mnth.ersstv6.clim19912020.dmi_current.txt']
def read(url):
 for i in range(3):
  try:
   with urlopen(url,timeout=45) as r:return r.read().decode('utf8','replace')
  except OSError as err:
   if i==2:raise
   time.sleep(65 if getattr(err,'code',0)==429 else 3+i*4)
def ocean(i):
 s=read(URL[i]);a={}
 if i==0:
  for row in s.splitlines():
   m=re.match(r'\s*(\d\d)([A-Z]{3})(\d{4})',row)
   if not m:continue
   d=date(int(m[3]),'JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC'.split().index(m[2])+1,int(m[1]))
   vals=re.findall(r'-?\d+\.\d+',row[m.end():]);
   if len(vals)==8 and d+3*DAY<=TODAY:a[str(d)]=float(vals[5])
 elif i==1:
  for row in re.findall(r'<tr\b[^>]*>(.*?)</tr>',s,re.S|re.I):
   cells=[re.sub('<[^>]*>','',v).strip() for v in re.findall(r'<t[hd]\b[^>]*>(.*?)</t[hd]>',row,re.S|re.I)]
   if cells and re.fullmatch('[12][0-9]{3}',cells[0]):
    for j,v in enumerate(cells[1:13],1):
     if re.fullmatch(r'-?\d\.\d+',v):a[f'{cells[0]}-{j:02}']=float(v)
 else:
  for row in s.splitlines():
   z=row.split()
   if len(z)==5 and re.fullmatch(r'\d{4}',z[0]) and z[1].isdigit() and abs(float(z[4]))<8:a[f'{z[0]}-{int(z[1]):02}']=float(z[4])
 out=sorted((k,v) for k,v in a.items() if '2000'<=k<=str(TODAY) and abs(v)<8)
 if len(out)<250:raise ValueError('指数序列不完整 '+str(i))
 print(['Niño 3.4','RONI','DMI'][i],out[-2:],flush=True);return out

def weather(job):
 group,start,fc=job
 params=dict(latitude=','.join(str(p[2]) for p in group),longitude=','.join(str(p[3]) for p in group),daily='precipitation_sum,temperature_2m_max',timezone='auto',start_date=start,end_date=TODAY+(6 if fc else -2)*DAY)
 if not fc:params['models']='era5'
 url=('https://api.open-meteo.com/v1/forecast' if fc else 'https://archive-api.open-meteo.com/v1/archive')+'?'+urlencode(params,safe=',')
 raw=json.loads(read(url));res={}
 for p,b in zip(group,raw if isinstance(raw,list) else [raw],strict=True):
  if abs(b['latitude']-p[2])>.45 or abs(b['longitude']-p[3])>.45:raise ValueError(p[1])
  d=b['daily'];res[p[1]]={k:[r,t] for k,r,t in zip(d['time'],d['precipitation_sum'],d['temperature_2m_max'],strict=True) if r is not None and t is not None and 0<=r<2000 and -60<t<65}
 print('预报' if fc else '历史',group[0][1],len(res[group[0][1]]),flush=True);return res

def collect(old):
 start=date.fromisoformat(old['end'])-45*DAY
 obs=old.get('obs',{});forecast={};errors=[]
 with ThreadPoolExecutor(3) as pool:
  oceanjobs=[pool.submit(ocean,i) for i in range(3)]
  jobs=[(POINTS[i:i+3],TODAY if fc else start,fc) for fc in [False,True] for i in range(0,len(POINTS),3)]
  work=[]
  for j in jobs:
   work.append(pool.submit(weather,j))
  for job,future in zip(jobs,work):
   try:part=future.result()
   except Exception as exc:
    if not job[2]:raise
    errors.append(job[0][1]+'等预报缺失');print(exc);continue
   for name,data in part.items():
    if job[2]:
     if len(data)==7:forecast[name]=data
    else:obs.setdefault(name,{}).update(data)
  indices=[f.result() for f in oceanjobs]
 end=min(max(obs[p[1]]) for p in POINTS)
 if old and (end<old['end'] or any(x[-1][0]<y[-1][0] for x,y in zip(indices,old['indices']))):raise ValueError('来源日期回退，保留原快照')
 for _,n,*_ in POINTS:
  if sum(k<=end for k in obs[n])!=(date.fromisoformat(end)-date(2015,1,1)).days+1:raise ValueError(n+' 历史缺测')
 print('共同截止',end,'预报点',len(forecast));return dict(version=1,points=POINTS,urls=URL,indices=indices,obs=obs,fc=forecast,end=end,today=str(TODAY),errors=errors)

def validate(data, live):
    if data['version'] != 1 or list(map(tuple, data['points'])) != POINTS:
        raise ValueError('首页数据格式或代表点列表不匹配')
    end = date.fromisoformat(data['end'])
    first = date.fromisoformat(data['today'])
    if live and (first != TODAY or not 0 <= (first-end).days <= 10):
        raise ValueError('历史更新滞后或日期异常')
    if len(data['indices']) != 3 or any(len(s) < 250 for s in data['indices']):
        raise ValueError('海温指数不全')
    forecast_dates = {str(first+i*DAY) for i in range(7)}
    for _, name, *_ in POINTS:
        if data['end'] not in data['obs'][name]:
            raise ValueError('缺少历史数据：'+name)
        if live and set(data['fc'].get(name, {})) != forecast_dates:
            raise ValueError('预报未齐：'+name)


def build(live=False):
    html = (ROOT/'index.html').read_text(encoding='utf8')
    marker = '<script type="application/json" id="payload">'
    head, rest = html.split(marker, 1)
    raw, tail = rest.split('</script>', 1)
    seed = json.loads(raw)
    validate(seed, False)
    if live:
        result = collect(seed)
        validate(result, True)
        raw = json.dumps(result,ensure_ascii=False,separators=(',',':'),allow_nan=False)
        html = head+marker+raw.replace('</','<\\/')+'</script>'+tail
    output = ROOT/'_site'/'index.html'
    output.parent.mkdir(exist_ok=True)
    output.write_bytes(html.encode('utf8'))
    print('已生成',output)


if __name__ == '__main__':
    if sys.argv[1:] not in (['--offline'], ['--refresh']):
        raise SystemExit('python refresh.py --offline | --refresh')
    build(sys.argv[1] == '--refresh')

