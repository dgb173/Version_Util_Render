"""Bounded, read-only source checks from the same runner used by the bot."""
from concurrent.futures import ThreadPoolExecutor
import json
import http.cookiejar
import time
import urllib.error
import urllib.request

HOSTS = (
    "https://www.nowgoal.net",
    "https://nowgoal.net",
    "https://live.nowgoal.life",
    "https://www.nowgoal17.top",
    "https://www.nowgoal16.top",
    "https://nowgoal831.com",
    "https://nowgoal828.com",
    "https://nowgoal888.com",
    "https://www.nowgoal15.top",
    "https://www.nowgoal26.com",
    "https://live10.goaloo28.com",
    "https://live1.goaloo28.com",
)
PATHS = ("/", "/gf/data/bf_en-idn.js", "/gf/data/finish/bf_en-idn.js",
         "/gf/data/odds/en/goal8.xml", "/match/h2h-3085423")


def check(pair):
    host, path = pair
    url = host + path
    if "/gf/" in path:
        url += "?" + str(int(time.time() * 1000))
    request = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Referer": host + "/", "Accept": "*/*",
    })
    result = {"url": url}
    try:
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        if "/gf/" in path:
            try:
                with opener.open(urllib.request.Request(host + "/", headers=dict(request.header_items())), timeout=12) as home:
                    result["home_status"] = home.status
            except urllib.error.HTTPError as error:
                result["home_status"] = error.code
        with opener.open(request, timeout=12) as response:
            body = response.read(2_000_000)
            result.update(status=response.status, final_url=response.url,
                          bytes=len(body), rows=body.count(b"A["),
                          content_type=response.headers.get("Content-Type"))
            if len(body) < 100:
                result["message"] = body.decode("utf-8", "replace")
    except urllib.error.HTTPError as error:
        result.update(status=error.code)
    except Exception as error:
        result.update(error=str(error))
    return result


if __name__ == "__main__":
    with ThreadPoolExecutor(max_workers=5) as executor:
        for result in executor.map(check, [(h, p) for h in HOSTS for p in PATHS]):
            print(json.dumps(result), flush=True)
