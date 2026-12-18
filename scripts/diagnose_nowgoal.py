import urllib.request as u,http.cookiejar,re
for h in ['https://www.goaloo.com','https://www.goaloo28.com','https://live.nowgoal.life','https://www.futebolscore.com']:
 o=u.build_opener(u.HTTPCookieProcessor(http.cookiejar.CookieJar()))
 def get(p):
  with o.open(u.Request(h+p,headers={'User-Agent':'Mozilla/5.0','Referer':h+'/'}),timeout=10) as r:return r.read().decode('utf8','replace')
 for p in ['/','/football/results','/match/h2h-3085423']:
  try:
   t=get(p)
   a=re.search(r'_bfTxtByTime\s*=\s*"([^"]+)"',t)
   if a:
    b=get(a[1]);print(h,a[1],b.count('A['),ascii(re.findall(r'A\[\d+\]=.*',b)[:1])[:130])
   else:print(h,p,len(t),'table_v1' in t,ascii(re.findall("hName: '([^']+)",t)))
  except Exception as e:print(h,p,e)
