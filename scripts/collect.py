#!/usr/bin/env python3
"""
Site articles snapshot archiver (global concurrent)
- enumerate publishers -> recent articles -> latest 2 issues per issue-number family
- fetch full article details -> diff against local snapshot -> flag tampering
- output data/issues/{issue}/{merchant_id}.json + data/index.json + data/tamper_log.json
- files only rewritten when changed -> git diff = tamper evidence
"""
import json, urllib.request, base64, hashlib, sys, os, time, threading
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

ADMIN = os.environ["ADMIN_API"]            # Actions secret
CAPI  = os.environ["TARGET_CAPI"]          # Actions secret
DATA  = os.environ.get("DATA_DIR", "data")
CST   = timezone(timedelta(hours=8))
WATCH = ["content","append_content","paid_images","intro","intro_images",
         "title","price","lottery_number","win_tag","win_tag2","status","issue_no"]
UA = {"User-Agent":"Mozilla/5.0 (Linux; Android 13; 2304FPN6DC Build/TKQ1.221114.001; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/118.0.0.0 Mobile Safari/537.36 XWEB/1180075 MMWEBSDK/20231002 MMWEBID/62286 MicroMessenger/8.0.44.2502(0x28002C3D) WeChat/arm64 Weixin NetType/WIFI Language/zh_CN ABI/arm64"}
WORKERS = int(os.environ.get("WORKERS","20"))

_tls = threading.local()
def _sess():
    s = getattr(_tls, "s", None)
    if s is None:
        s = requests.Session()
        s.headers.update(UA)
        _tls.s = s
    return s

def g(url, retries=3):
    for i in range(retries):
        try:
            return _sess().get(url, timeout=25).json()
        except Exception:
            if i == retries-1: raise
            time.sleep(1.2*(i+1))

def now(): return datetime.now(CST).isoformat(timespec="seconds")
def sha(s): return hashlib.sha256((s or "").encode()).hexdigest()[:16]

def publishers():
    out, page = [], 1
    while True:
        d = g(f"{ADMIN}/users/list?type=publisher&page={page}&limit=100")
        items = d.get("data", d)
        lst = items.get("list") or items.get("items") or (items if isinstance(items, list) else [])
        if not lst: break
        out += lst
        if len(lst) < 100 or page > 10: break
        page += 1
    return out

def merchant_page(mid, p):
    d = g(f"{CAPI}/merchant/articles/{mid}?page={p}&page_size=100")
    items = d.get("data", d)
    return items.get("list") or (items if isinstance(items, list) else [])

def _iss(a): return str(a.get("issueNo") or a.get("issue_no") or "")

def pick_issues(arts):
    """Latest 2 issues per issue-number-length family; pseudo-issue 1000 excluded."""
    fam = {}
    for a in arts:
        iss = _iss(a)
        if not iss or iss == "1000": continue
        fam.setdefault(len(iss), set()).add(iss)
    sel = set()
    for ss in fam.values():
        try: top = sorted(ss, key=lambda x: int(x), reverse=True)[:2]
        except ValueError: top = sorted(ss, reverse=True)[:2]
        sel.update(top)
    return sel

def merchant_articles(mid, max_pages=15):
    """Fetch newest-first pages until a whole page contains NO target-issue
    article (issue families interleave in time, so tail-check truncation is
    unsound). Bounded by max_pages; huge merchants mark truncation."""
    out = []
    zero_streak = 0
    for p in range(1, max_pages+1):
        try: lst = merchant_page(mid, p)
        except Exception: break
        if not lst: break
        out += lst
        if len(lst) < 100: break
        target = pick_issues(out)
        if not target: break
        if any(_iss(a) in target for a in lst):
            zero_streak = 0
        else:
            zero_streak += 1
            if zero_streak >= 2: break
    return out

def article_detail(aid):
    d = g(f"{ADMIN}/articles/{aid}")
    return d.get("data", d)

def norm_record(det, expert=""):
    imgs = det.get("paid_images") or []
    if isinstance(imgs, str): imgs = [imgs]
    return {
        "id": det.get("id"), "title": det.get("title") or "", "price": det.get("price"),
        "status": det.get("status"), "issue_no": str(det.get("issue_no") or ""),
        "category_id": det.get("category_id"), "expert": expert,
        "content": det.get("content") or "", "append_content": det.get("append_content") or "",
        "intro": det.get("intro") or "", "paid_images": imgs,
        "intro_images": det.get("intro_images") or [],
        "lottery_number": det.get("lottery_number"),
        "win_tag": det.get("win_tag"), "win_tag2": det.get("win_tag2"),
        "sales": det.get("sales"),
        "create_time": det.get("create_time"), "update_time": det.get("update_time"),
        "sha": sha((det.get("content") or "")+"|"+(det.get("append_content") or "")+"|"+json.dumps(imgs)),
    }


def is_backdated(rec, first_seen, grace_min=60):
    """True if article existed >grace_min before first capture (survived a full
    scan cycle unseen -> coverage miss or backdated insert). Fresh publishes
    within one scan cycle are normal business, not tampering."""
    ct = rec.get("create_time")
    if not ct: return False
    try:
        created = datetime.strptime(str(ct)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST)
        seen = datetime.fromisoformat(first_seen)
        return (seen - created).total_seconds() > grace_min * 60
    except Exception:
        return False

SETTLE_FIELDS = {"lottery_number", "win_tag", "win_tag2", "status"}

def diff_article(old, new):
    ch = {}
    for f in WATCH:
        if old.get(f) == new.get(f): continue
        if f in SETTLE_FIELDS and not old.get(f):
            continue  # first-settlement fill (null/empty -> value) is platform routine
        ch[f] = {"old": old.get(f), "new": new.get(f)}
    return ch or None

def load_json(p):
    try: return json.load(open(p, encoding="utf-8"))
    except Exception: return None

def dump(path, obj):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    s = json.dumps(obj, ensure_ascii=False, indent=1, sort_keys=True)
    if os.path.exists(path) and open(path, encoding="utf-8").read() == s: return False
    open(path, "w", encoding="utf-8").write(s); return True

def main():
    ts = now()
    pubs = publishers()
    wl = os.environ.get("SCAN_MERCHANTS")
    if wl:
        ids = {int(x) for x in wl.split(",") if x.strip()}
        pubs = [p for p in pubs if p.get("id") in ids]
    print(f"[{ts}] publishers={len(pubs)}", flush=True)

    mart = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(merchant_articles, m["id"]): m for m in pubs}
        for f in as_completed(futs):
            m = futs[f]
            try: mart[m["id"]] = f.result()
            except Exception: mart[m["id"]] = []
    print("merchant lists fetched", flush=True)

    tasks = []
    for m in pubs:
        mid, name = m["id"], m.get("nickname") or str(m["id"])
        arts = mart.get(mid) or []
        issues = pick_issues(arts)
        for a in arts:
            if _iss(a) in issues:
                tasks.append((mid, name, _iss(a), a["id"], a.get("expertName","")))
    # carry-forward: previously captured articles stay monitored even if the
    # listing pagination jitters them out (batch-publish timestamp ties make
    # page boundaries unstable). grouped per (issue, merchant) file in scope.
    seen = {(t[0], t[2], t[3]) for t in tasks}
    carried = 0
    scope = {(t[0], t[2]) for t in tasks}
    for (mid, iss) in sorted(scope):
        fpath = os.path.join(DATA, "issues", iss, f"{mid}.json")
        old = load_json(fpath) or {}
        for oa in old.get("articles", []):
            if not isinstance(oa, dict) or not oa.get("id"): continue
            if (mid, iss, oa["id"]) not in seen:
                tasks.append((mid, old.get("merchant_name") or str(mid), iss, oa["id"], oa.get("expert", "")))
                seen.add((mid, iss, oa["id"])); carried += 1
    if os.environ.get("SCAN_LATEST_ONLY"):
        fam = {}
        for t in tasks:
            fam.setdefault(len(t[2]), set()).add(t[2])
        keep = {}
        for ln, ss in fam.items():
            try: keep[ln] = set(sorted(ss, key=lambda x: int(x), reverse=True)[:2])
            except ValueError: keep[ln] = set(sorted(ss, reverse=True)[:2])
        tasks = [t for t in tasks if t[2] in keep.get(len(t[2]), ())]
        kept = sorted({i for v in keep.values() for i in v})
        print(f"SCAN_LATEST_ONLY: issues={kept} tasks={len(tasks)}", flush=True)
    print(f"target articles={len(tasks)} (carried-forward={carried})", flush=True)

    skip_fetch = {}
    scan_cats = os.environ.get("SCAN_CATS")
    if scan_cats:
        cats = {int(x) for x in scan_cats.split(",") if x.strip()}
        for t in list(tasks):
            mid, iss, aid = t[0], t[2], t[3]
            old = load_json(os.path.join(DATA, "issues", iss, f"{mid}.json")) or {}
            om = {str(x["id"]): x for x in old.get("articles", [])}
            oa = om.get(str(aid))
            if oa is not None and oa.get("category_id") not in cats:
                skip_fetch[aid] = True
        if skip_fetch:
            print(f"SCAN_CATS={sorted(cats)}: passthrough={len(skip_fetch)} fetch={len(tasks)-len(skip_fetch)}", flush=True)
    details = {}
    def one(t):
        if t[3] in skip_fetch: return (t, "SKIP", None)
        try: return (t, article_detail(t[3]), None)
        except Exception as e: return (t, None, str(e)[:120])
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for t, det, err in ex.map(one, tasks):
            details[t[3]] = (det, err)
    print(f"details fetched={len(details)}", flush=True)

    by = {}
    for t in tasks:
        mid, name, iss, aid, expert = t
        by.setdefault((iss, mid), {"name": name, "items": []})["items"].append((aid, expert))
    tamper_events, mstats, changed_files = [], {}, 0
    for (iss, mid), grp in by.items():
        name = grp["name"]
        fpath = os.path.join(DATA, "issues", iss, f"{mid}.json")
        old = load_json(fpath) or {}
        old_map = {str(x["id"]): x for x in old.get("articles", [])}
        new_arts, tcount = [], 0
        for aid, expert in grp["items"]:
            if aid in skip_fetch and str(aid) in old_map:
                new_arts.append(old_map[str(aid)]); continue
            det, err = details.get(aid, (None, "missing"))
            if det is None:
                if str(aid) in old_map:
                    keep = dict(old_map[str(aid)])
                    miss = (keep.get("detail_missing") or 0) + 1
                    keep["detail_missing"] = miss
                    if miss >= 3:
                        tcount += 1
                        tamper_events.append({"at": ts, "article_id": aid, "merchant_id": mid,
                            "merchant": name, "issue": iss, "fields": ["__removed__"],
                            "title": (keep.get("title") or "")[:80]})
                        continue  # dropped from snapshot after sustained absence
                    new_arts.append(keep); continue
                new_arts.append({"id": aid, "error": err}); continue
            rec = norm_record(det, expert)
            o = old_map.get(str(aid))
            if o and (o.get("sha") != rec["sha"] or diff_article(o, rec)):
                ch = diff_article(o, rec) or {}
                rec["changes"] = (o.get("changes") or []) + [{"at": ts, "fields": ch}]
                rec["first_seen"] = o.get("first_seen", ts)
                rec["tampered"] = True; tcount += 1
                tamper_events.append({"at": ts, "article_id": aid, "merchant_id": mid,
                    "merchant": name, "issue": iss, "fields": list(ch.keys()),
                    "title": rec["title"][:80]})
            elif o:
                rec["first_seen"] = o.get("first_seen", ts)
                if o.get("changes"): rec["changes"], rec["tampered"] = o["changes"], True
            else:
                rec["first_seen"] = ts
                if old_map and is_backdated(rec, ts):  # baseline existed + old create_time -> suspicious insert
                    rec["tampered"] = True
                    tcount += 1
                    tamper_events.append({"at": ts, "article_id": aid, "merchant_id": mid,
                        "merchant": name, "issue": iss, "fields": ["__added__"],
                        "title": (rec.get("title") or "")[:80]})
            new_arts.append(rec)
        doc = {"merchant_id": mid, "merchant_name": name, "issue": iss,
               "article_count": len(new_arts), "articles": new_arts}
        if dump(fpath, doc): changed_files += 1
        st = mstats.setdefault(mid, {"merchant_id": mid, "name": name, "articles": 0, "issues": [], "tampered": 0})
        st["articles"] += len(new_arts); st["issues"].append(iss); st["tampered"] += tcount

    old_idx = load_json(os.path.join(DATA, "index.json")) or {}
    tamper_log = ((old_idx.get("tamper_log") or []) + tamper_events)[-2000:]
    issues_summary = {}
    for (iss, mid), grp in by.items():
        s = issues_summary.setdefault(iss, {"merchants": 0, "articles": 0, "tampered_events": 0})
        s["merchants"] += 1; s["articles"] += len(grp["items"])
    for e in tamper_events:
        issues_summary.setdefault(e["issue"], {"merchants":0,"articles":0,"tampered_events":0})["tampered_events"] += 1
    idx = {"generated_at": ts,
        "run": {"publishers": len(pubs), "articles_scanned": len(tasks),
                "changed_articles": len(tamper_events), "files_changed": changed_files},
        "issues": dict(sorted(issues_summary.items(), reverse=True)),
        "merchants": sorted(mstats.values(), key=lambda r: r.get("merchant_id",0)),
        "tamper_log": tamper_log}
    dump(os.path.join(DATA, "index.json"), idx)
    if tamper_events:
        dump(os.path.join(DATA, "tamper_log.json"), {"updated_at": ts, "events": tamper_log})
    print(f"articles={len(tasks)} CHANGED={len(tamper_events)} files_changed={changed_files}")
    return 0

if __name__ == "__main__":
    sys.exit(main())
