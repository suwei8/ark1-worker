#!/usr/bin/env python3
"""
Site articles snapshot archiver (global concurrent)
- enumerate publishers -> recent articles -> latest 2 issues per issue-number family
- fetch full article details -> diff against local snapshot -> flag tampering
- output data/issues/{issue}/{merchant_id}.json + data/index.json + data/tamper_log.json
- files only rewritten when changed -> git diff = tamper evidence
"""
import json, urllib.request, urllib.error, base64, hashlib, sys, os, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

ADMIN = os.environ["ADMIN_API"]      # GitHub secret 注入
CAPI  = os.environ.get("TARGET_CAPI")  # GitHub secret 注入
DATA  = os.environ.get("DATA_DIR", "data")
CST   = timezone(timedelta(hours=8))
WATCH = ["content","append_content","paid_images","intro","intro_images",
         "title","price","lottery_number","win_tag","win_tag2","status","issue_no"]
UA = {"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

def g(url, retries=3):
    for i in range(retries):
        try:
            r = urllib.request.Request(url, headers=UA)
            return json.loads(urllib.request.urlopen(r, timeout=25).read())
        except Exception as e:
            if i == retries-1: raise
            time.sleep(1.5*(i+1))

def now():
    return datetime.now(CST).isoformat(timespec="seconds")

def sha(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:16]

# ---------- 1. 全部发布者 ----------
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

# ---------- 2. 商家近期文章(列表) ----------
def merchant_articles(mid, pages=3):
    out = []
    for p in range(1, pages+1):
        try:
            d = g(f"{CAPI}/merchant/articles/{mid}?page={p}&page_size=100")
        except Exception:
            break
        items = d.get("data", d)
        lst = items.get("list") or (items if isinstance(items, list) else [])
        if not lst: break
        out += lst
        if len(lst) < 100: break
    return out

def pick_issues(arts):
    """按"期号位数族"分组，各族取数值最大2个期号。排除伪期号1000(公告)。"""
    fam = {}
    for a in arts:
        iss = str(a.get("issueNo") or a.get("issue_no") or "")
        if not iss or iss == "1000": continue
        fam.setdefault(len(iss), set()).add(iss)
    sel = set()
    for ln, ss in fam.items():
        try:
            top = sorted(ss, key=lambda x: int(x), reverse=True)[:2]
        except ValueError:
            top = sorted(ss, reverse=True)[:2]
        sel.update(top)
    return sel

# ---------- 3. 文章详情 ----------
def article_detail(aid):
    d = g(f"{ADMIN}/articles/{aid}")
    return d.get("data", d)

def norm_record(det, expert=""):
    imgs = det.get("paid_images") or []
    if isinstance(imgs, str): imgs = [imgs]
    rec = {
        "id": det.get("id"),
        "title": det.get("title") or "",
        "price": det.get("price"),
        "status": det.get("status"),
        "issue_no": str(det.get("issue_no") or ""),
        "category_id": det.get("category_id"),
        "expert": expert,
        "content": det.get("content") or "",
        "append_content": det.get("append_content") or "",
        "intro": det.get("intro") or "",
        "paid_images": imgs,
        "intro_images": det.get("intro_images") or [],
        "lottery_number": det.get("lottery_number"),
        "win_tag": det.get("win_tag"), "win_tag2": det.get("win_tag2"),
        "sales": det.get("sales"),
        "create_time": det.get("create_time"),
        "update_time": det.get("update_time"),
        "sha": sha((det.get("content") or "") + "|" + (det.get("append_content") or "") + "|" + json.dumps(imgs)),
    }
    return rec

def diff_article(old, new):
    """返回变化的字段及old/new，无变化返回None"""
    ch = {}
    for f in WATCH:
        if old.get(f) != new.get(f):
            ch[f] = {"old": old.get(f), "new": new.get(f)}
    return ch or None

def load_json(path):
    try:
        return json.load(open(path, encoding="utf-8"))
    except Exception:
        return None

def dump(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    s = json.dumps(obj, ensure_ascii=False, indent=1, sort_keys=True)
    if os.path.exists(path) and open(path, encoding="utf-8").read() == s:
        return False
    open(path, "w", encoding="utf-8").write(s)
    return True

def process_merchant(m, ts, tamper_events):
    mid = m["id"]; name = m.get("nickname") or str(mid)
    arts = merchant_articles(mid)
    if not arts:
        return {"merchant_id": mid, "name": name, "articles": 0, "issues": [], "tampered": 0, "skipped": "no_articles"}
    issues = pick_issues(arts)
    if not issues:
        return {"merchant_id": mid, "name": name, "articles": 0, "issues": [], "tampered": 0, "skipped": "no_target_issue"}
    target = [a for a in arts if str(a.get("issueNo") or a.get("issue_no")) in issues]
    expert_map = {a["id"]: a.get("expertName","") for a in target}
    by_issue = {}
    for a in target:
        iss = str(a.get("issueNo") or a.get("issue_no"))
        by_issue.setdefault(iss, []).append(a)
    total_new, total_chg = 0, 0
    for iss, alist in by_issue.items():
        fpath = os.path.join(DATA, "issues", iss, f"{mid}.json")
        old = load_json(fpath) or {"articles": {}}
        old_map = {str(x["id"]): x for x in old.get("articles", [])}
        new_arts = []
        for a in alist:
            aid = a["id"]
            try:
                det = article_detail(aid)
            except Exception as e:
                # 抓不到详情则沿用旧记录（若有），否则记录错误占位
                if str(aid) in old_map:
                    new_arts.append(old_map[str(aid)]); continue
                new_arts.append({"id": aid, "error": str(e)[:120]}); continue
            rec = norm_record(det, expert_map.get(aid,""))
            o = old_map.get(str(aid))
            if o and o.get("sha") != rec["sha"] or (o and diff_article(o, rec)):
                ch = diff_article(o, rec) or {}
                rec["changes"] = (o.get("changes") or []) + [{"at": ts, "fields": ch}]
                rec["first_seen"] = o.get("first_seen", ts)
                rec["tampered"] = True
                total_chg += 1
                tamper_events.append({
                    "at": ts, "article_id": aid, "merchant_id": mid,
                    "merchant": name, "issue": iss,
                    "fields": list(ch.keys()),
                    "title": rec["title"][:80],
                })
            elif o:
                rec["first_seen"] = o.get("first_seen", ts)
                if o.get("changes"): rec["changes"] = o["changes"]; rec["tampered"] = True
            else:
                rec["first_seen"] = ts
                total_new += 1
            new_arts.append(rec)
        doc = {
            "merchant_id": mid, "merchant_name": name,
            "issue": iss, "snapshot_at": ts,
            "article_count": len(new_arts),
            "articles": new_arts,
        }
        # snapshot_at 每次变化会导致文件每次都改 → 去掉该字段，改用index记录run时间
        doc.pop("snapshot_at")
        dump(fpath, doc)
    return {"merchant_id": mid, "name": name,
            "articles": len(target), "issues": sorted(issues),
            "tampered": total_chg, "new": total_new}

def main():
    ts = now()
    pubs = publishers()
    print(f"[{ts}] publishers={len(pubs)}", flush=True)
    tamper_events = []
    results = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(process_merchant, m, ts, tamper_events): m for m in pubs}
        for f in as_completed(futs):
            try:
                results.append(f.result())
            except Exception as e:
                m = futs[f]
                results.append({"merchant_id": m["id"], "name": m.get("nickname"), "error": str(e)[:200], "articles":0,"issues":[],"tampered":0})
    # 汇总 index
    old_idx = load_json(os.path.join(DATA, "index.json")) or {}
    tamper_log = (old_idx.get("tamper_log") or []) + tamper_events
    tamper_log = tamper_log[-2000:]
    issues_summary = {}
    for r in results:
        for iss in r.get("issues", []):
            s = issues_summary.setdefault(iss, {"merchants": 0, "articles": 0, "tampered_events": 0})
            s["merchants"] += 1; s["articles"] += r.get("articles",0)
    for e in tamper_events:
        issues_summary.setdefault(e["issue"], {"merchants":0,"articles":0,"tampered_events":0})
        issues_summary[e["issue"]]["tampered_events"] += 1
    idx = {
        "generated_at": ts,
        "run": {"publishers": len(pubs), "articles_scanned": sum(r.get("articles",0) for r in results),
                "new_articles": sum(r.get("new",0) for r in results),
                "changed_articles": sum(r.get("tampered",0) for r in results)},
        "issues": dict(sorted(issues_summary.items(), reverse=True)),
        "merchants": sorted(results, key=lambda r: r.get("merchant_id",0)),
        "tamper_log": tamper_log,
    }
    dump(os.path.join(DATA, "index.json"), idx)
    if tamper_events:
        tpath = os.path.join(DATA, "tamper_log.json")
        dump(tpath, {"updated_at": ts, "events": tamper_log})
    print(f"articles={idx['run']['articles_scanned']} new={idx['run']['new_articles']} CHANGED={idx['run']['changed_articles']}")
    return 0

if __name__ == "__main__":
    sys.exit(main())
