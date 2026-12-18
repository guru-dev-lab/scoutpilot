import freshness as f
from datetime import datetime,timezone
def row(src,time,kind='remote'):
    return (src,'2026-12-18T10:00:00Z','2026-12-18T'+time+'Z',kind)
rows=[row('ashby','10:15:00'),row('ashby','12:00:00'),row('jooble','12:00:01'),row('lever','10:02:00'),row('ashby','13:00:00','onsite'),('indeed','2026-12-18','2026-12-18T11:00:00Z','remote')]
out=f.compute(iter(rows),late_after_min=120)
r=out['remote_by_source']
assert sum(v['n'] for v in r.values())==out['remote_all_sources']['n']==3
assert r['ashby']['within_15m']==1 and r['ashby']['over_120m']==0
assert r['jooble']['over_120m']==r['jooble']['found_late']==1
assert r['lever']['excluded']=={'estimate':1} and r['indeed']['excluded']=={'date_only':1}
assert not f.compute(rows,datetime(2026,12,18,11,tzinfo=timezone.utc),'posted')['remote_by_source']
print('remote passed')
