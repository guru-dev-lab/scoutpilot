import jobspy,scraper,freshness
from unittest.mock import patch
from datetime import datetime,timezone
from jobspy.model import JobResponse
original=jobspy.Indeed
def offline(self,scraper_input):
    self.scraper_input=scraper_input
    self.base_url='https://example.invalid'
    self.seen_urls=set()
    job=dict(key='example',description={'html':'Remote'},attributes=[],datePublished=int(datetime(2026,12,18,10,7,tzinfo=timezone.utc).timestamp()*1000),employer=None,title='Analyst',compensation={'baseSalary':None,'estimated':None},location={'countryCode':'US','formatted':{'long':'Remote'}})
    return JobResponse(jobs=[self._process_job(job)])
with patch.object(original,'scrape',offline):
    frame=scraper._jobspy_with_times(site_name=['indeed'],search_term='analyst',verbose=1)
assert jobspy.Indeed is original
stamp=scraper._normalize_posted_at(str(frame.iloc[0].date_posted))
assert freshness.lag_minutes(stamp,'2026-12-18T10:12:00Z')==(5.0,''),stamp
with patch.object(scraper,'scrape_jobs',side_effect=TimeoutError):
    try: scraper._jobspy_with_times(site_name=['indeed'])
    except TimeoutError: pass
assert jobspy.Indeed is original
print('Indeed passed')
import pandas as pd
from datetime import date
def mixed(**kwargs):
    result=offline(jobspy.Indeed(),type('Input',(),{'description_format':'html'})())
    url=result.jobs[0].job_url
    return pd.DataFrame({'site':['indeed','google','indeed'],'job_url':[url,url,'other'],'date_posted':[date(2026,12,18)]*3})
with patch.object(scraper,'scrape_jobs',mixed):
    results=scraper._jobspy_with_times(site_name=['indeed','google'])
    assert results.date_posted.tolist()==[stamp,date(2026,12,18),date(2026,12,18)]
print('mixed passed')
