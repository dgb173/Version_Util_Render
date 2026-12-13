"""Bounded, read-only source checks from the same runner used by the bot."""
from concurrent.futures import ThreadPoolExecutor
import json
import http.cookiejar
import time
import urllib.error
import urllib.request

HOSTS = (
    "https://th.thscore.today",
    "https://www.thscore5.com",
    "https://live.thscore.cc",
    "https://live.goaloo.live",
    "https://www.thscore99.com",
    "https://m.nowgoal.net",
    "https://liveapi.futebolscore88.com",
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
        result.update(status=error.code, server=error.headers.get("Server"),
                      preview=error.read(350).decode("utf-8", "replace"))
    except Exception as error:
        result.update(error=str(error))
    return result


if __name__ == "__main__":
    import os
    if os.getenv("SOURCE_CLIENT") == "regional":
        for host in ("https://th.thscore.today", "https://www.thscore5.com"):
            opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
            headers = {"User-Agent": "Mozilla/5.0", "Referer": host + "/"}
            for path, data in (("/Ajax/SetLanguage", b"module=1"), ("/", None),
                               ("/gf/data/bf_en-idn.js", None),
                               ("/gf/data/bf_th.js", None),
                               ("/gf/data/finish/bf_en-idn.js", None),
                               ("/gf/data/finish/bf_th.js", None),
                               ("/match/h2h-3085423", None)):
                try:
                    with opener.open(urllib.request.Request(host + path, data=data, headers=headers), timeout=12) as response:
                        body = response.read().decode("utf-8-sig", "replace")
                        import re
                        print(json.dumps({"url": host + path, "status": response.status, "bytes": len(body),
                                          "rows": body.count("A["), "home": re.findall(r"hName:\s*'([^']*)'", body)[:1],
                                          "data_paths": re.findall(r"(?:_bfTxtByTime|_scoreTxt)\s*=\s*[\"']([^\"']+)", body)}), flush=True)
                except Exception as error:
                    print(json.dumps({"url": host + path, "error": str(error)}), flush=True)
    elif os.getenv("SOURCE_CLIENT") == "curl":
        from curl_cffi import requests
        for host in ("https://www.nowgoal.net", "https://live.nowgoal.life", "https://live10.goaloo28.com"):
            try:
                session = requests.Session(impersonate="chrome")
                home = session.get(host + "/", timeout=15)
                print(json.dumps({"url": host, "client": "curl", "status": home.status_code,
                                  "bytes": len(home.content), "server": home.headers.get("server"),
                                  "preview": home.text[:250] if home.status_code != 200 else ""}), flush=True)
                for path in ("/gf/data/bf_en-idn.js", "/gf/data/finish/bf_en-idn.js", "/match/h2h-3085423"):
                    response = session.get(home.url.rstrip("/") + path, headers={"Referer": home.url}, timeout=15)
                    print(json.dumps({"url": response.url, "client": "curl", "status": response.status_code,
                                      "bytes": len(response.content), "rows": response.text.count("A["),
                                      "history": "table_v1" in response.text,
                                      "preview": response.text[:250] if response.status_code != 200 else ""}), flush=True)
            except Exception as error:
                print(json.dumps({"host": host, "error": str(error)}), flush=True)
    else:
        with ThreadPoolExecutor(max_workers=5) as executor:
            for result in executor.map(check, [(h, p) for h in HOSTS[:4] for p in PATHS]):
                print(json.dumps(result), flush=True)
