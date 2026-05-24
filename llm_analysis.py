"""
LLM Analysis — Reddit Post Tracker
====================================
Processes unanalyzed posts (llm_done=0) from SQLite.
Rotates across OpenRouter models (Grok, GPT-4.1-mini, etc.)
Extracts: caption, topics for image posts
          summary, topics for text/link posts

Run AFTER backfill:
    python llm_analysis.py                  # process all pending
    python llm_analysis.py --limit 500      # process first 500
    python llm_analysis.py --type image     # only image posts
    python llm_analysis.py --retry-failed   # re-run failed rows
"""

import argparse
import base64
import json
import os
import re
import sqlite3
import time
from datetime import datetime
from itertools import cycle

import requests
from dotenv import load_dotenv

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────

DB_PATH            = os.getenv("DB_PATH", "reddit_tracker.db")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
ANTHROPIC_API_KEY  = os.getenv("ANTHROPIC_API_KEY", "")

# Models to rotate through — edit in .env as comma-separated list
_raw_models = os.getenv(
    "OPENROUTER_MODELS",
    "x-ai/grok-3-mini,openai/gpt-4.1-mini,x-ai/grok-3-mini"   # grok-mini twice = 2:1 ratio
)
MODEL_POOL = [m.strip() for m in _raw_models.split(",") if m.strip()]

BATCH_SIZE    = int(os.getenv("LLM_BATCH_SIZE", 20))   # posts per commit
SLEEP_BETWEEN = float(os.getenv("LLM_SLEEP_SEC", 0.8)) # seconds between API calls
IMAGE_EXTS    = (".jpg", ".jpeg", ".png", ".gif", ".webp")

# ── DB helpers ────────────────────────────────────────────────────────────────

def get_con():
    return sqlite3.connect(DB_PATH)

def fetch_pending(limit: int, post_type: str | None, retry_failed: bool) -> list[dict]:
    con = get_con()
    con.row_factory = sqlite3.Row

    if retry_failed:
        where = "llm_done = -1"          # -1 = previously errored
    else:
        where = "llm_done = 0"

    if post_type:
        where += f" AND post_type = '{post_type}'"

    rows = con.execute(
        f"SELECT * FROM posts WHERE {where} ORDER BY created_utc DESC LIMIT ?",
        (limit,)
    ).fetchall()
    con.close()
    return [dict(r) for r in rows]

def save_analysis(post_id: str, data: dict, model: str):
    con = get_con()
    con.execute("""
        UPDATE posts SET
            caption   = :caption,
            topics    = :topics,
            llm_model = :llm_model,
            llm_done  = 1
        WHERE id = :id
    """, {**data, "llm_model": model, "id": post_id})
    con.commit()
    con.close()

def mark_failed(post_id: str, reason: str):
    con = get_con()
    con.execute(
        "UPDATE posts SET llm_done=-1, caption=? WHERE id=?",
        (f"ERROR: {reason[:200]}", post_id)
    )
    con.commit()
    con.close()

def pending_count() -> dict:
    con = get_con()
    rows = con.execute("""
        SELECT post_type, COUNT(*) as n
        FROM posts WHERE llm_done=0
        GROUP BY post_type
    """).fetchall()
    failed = con.execute("SELECT COUNT(*) FROM posts WHERE llm_done=-1").fetchone()[0]
    done   = con.execute("SELECT COUNT(*) FROM posts WHERE llm_done=1").fetchone()[0]
    con.close()
    breakdown = {r[0]: r[1] for r in rows}
    breakdown["_failed"] = failed
    breakdown["_done"]   = done
    return breakdown

# ── Image download ────────────────────────────────────────────────────────────

def fetch_image_b64(url: str) -> tuple[str, str] | tuple[None, None]:
    """Returns (base64_str, media_type) or (None, None) on failure."""
    try:
        r = requests.get(url, timeout=15, headers={"User-Agent": "RedditTracker/1.0"})
        r.raise_for_status()
        ext = url.split("?")[0].split(".")[-1].lower()
        media = {"png": "image/png", "gif": "image/gif",
                 "webp": "image/webp"}.get(ext, "image/jpeg")
        b64 = base64.standard_b64encode(r.content).decode()
        return b64, media
    except Exception as e:
        return None, None

# ── OpenRouter call ───────────────────────────────────────────────────────────

SYSTEM_PROMPT = """You are an analyst for Reddit posts. 
Reply ONLY with raw JSON — no markdown fences, no explanation.
For image posts use schema:
  {"caption": "string", "topics": ["tag1","tag2","tag3"]}
For text/link posts use schema:
  {"caption": "string", "topics": ["tag1","tag2","tag3"]}
caption = 1-2 sentence description of what the post is about.
topics  = 2-5 short keyword tags."""

def call_openrouter(model: str, text_prompt: str,
                    image_b64: str | None = None,
                    media_type: str = "image/jpeg") -> str:
    content = []
    if image_b64:
        content.append({
            "type": "image_url",
            "image_url": {"url": f"data:{media_type};base64,{image_b64}"}
        })
    content.append({"type": "text", "text": text_prompt})

    payload = {
        "model": model,
        "max_tokens": 300,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user",   "content": content},
        ],
    }
    resp = requests.post(
        "https://openrouter.ai/api/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {OPENROUTER_API_KEY}",
            "HTTP-Referer":  "https://reddit-tracker.local",
            "X-Title":       "RedditTracker",
        },
        json=payload,
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"]

# ── Anthropic fallback (vision) ───────────────────────────────────────────────

def call_anthropic(text_prompt: str,
                   image_b64: str | None = None,
                   media_type: str = "image/jpeg") -> str:
    import anthropic as _anth
    c = _anth.Anthropic(api_key=ANTHROPIC_API_KEY)
    content = []
    if image_b64:
        content.append({
            "type": "image",
            "source": {"type": "base64", "media_type": media_type, "data": image_b64}
        })
    content.append({"type": "text", "text": text_prompt})
    msg = c.messages.create(
        model="claude-sonnet-4-20250514",
        max_tokens=300,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": content}],
    )
    return msg.content[0].text

# ── JSON parser ───────────────────────────────────────────────────────────────

def parse_response(text: str) -> dict:
    text = re.sub(r"```(?:json)?|```", "", text).strip()
    try:
        d = json.loads(text)
        return {
            "caption": str(d.get("caption") or d.get("summary") or "")[:500],
            "topics":  ", ".join(d.get("topics", []))[:300],
        }
    except Exception:
        # best-effort: grab anything in quotes as topics
        return {
            "caption": text[:300],
            "topics":  "",
        }

# ── Analyze one post ──────────────────────────────────────────────────────────

def analyze_post(post: dict, model: str) -> tuple[dict, str]:
    """Returns (parsed_result, model_used)."""
    ptype  = post["post_type"]
    title  = post["title"] or ""
    url    = post["url"]   or ""

    if ptype == "image":
        b64, media = fetch_image_b64(url)
        prompt = f'Reddit post title: "{title}"\nDescribe the image and extract topics.'
        if b64:
            raw = call_openrouter(model, prompt, b64, media)
        else:
            # image unreachable — fall back to title-only text analysis
            prompt = f'Reddit image post (image unavailable). Title: "{title}". Infer caption and topics.'
            raw = call_openrouter(model, prompt)
    elif ptype == "text":
        body   = (post.get("selftext") or "")[:1000]
        prompt = f'Title: "{title}"\n\nBody: {body or "(empty)"}'
        raw    = call_openrouter(model, prompt)
    else:  # link / gallery
        prompt = f'Reddit post titled "{title}". URL: {url}. Summarise and tag.'
        raw    = call_openrouter(model, prompt)

    return parse_response(raw), model

# ── Main runner ───────────────────────────────────────────────────────────────

def run(limit: int, post_type: str | None, retry_failed: bool):
    counts = pending_count()
    print(f"\n📊 DB status:")
    print(f"   ✅ Done    : {counts.pop('_done', 0):,}")
    print(f"   ❌ Failed  : {counts.pop('_failed', 0):,}")
    for t, n in counts.items():
        print(f"   ⏳ Pending ({t}): {n:,}")

    posts = fetch_pending(limit, post_type, retry_failed)
    if not posts:
        print("\nNo pending posts to process.")
        return

    print(f"\n🚀 Processing {len(posts):,} posts …\n")

    model_cycle = cycle(MODEL_POOL)
    ok = err = 0

    for i, post in enumerate(posts, 1):
        model = next(model_cycle)
        pid   = post["id"]
        short = post["title"][:55] if post["title"] else "(no title)"

        try:
            result, used_model = analyze_post(post, model)
            save_analysis(pid, result, used_model)
            ok += 1
            print(f"  [{i:>5}/{len(posts)}] ✅ [{post['post_type']:7}] [{used_model.split('/')[-1][:14]}] {short}")
        except requests.HTTPError as e:
            status = e.response.status_code if e.response else "?"
            if status == 429:
                print(f"  [{i:>5}] ⏳ Rate limited — sleeping 15s …")
                time.sleep(15)
                # retry once with next model
                try:
                    model2 = next(model_cycle)
                    result, used_model = analyze_post(post, model2)
                    save_analysis(pid, result, used_model)
                    ok += 1
                    print(f"         ✅ Retried with {model2.split('/')[-1]}")
                except Exception as e2:
                    mark_failed(pid, str(e2))
                    err += 1
            else:
                mark_failed(pid, str(e))
                err += 1
                print(f"  [{i:>5}] ❌ HTTP {status} — {short}")
        except Exception as e:
            mark_failed(pid, str(e))
            err += 1
            print(f"  [{i:>5}] ❌ Error: {e} — {short}")

        # commit in batches + sleep to respect rate limits
        if i % BATCH_SIZE == 0:
            print(f"\n  … {ok} done, {err} failed so far …\n")
        time.sleep(SLEEP_BETWEEN)

    print(f"\n✅ Finished — {ok} analysed, {err} failed.")
    print(f"   Run with --retry-failed to re-process errors.\n")

# ── Entry ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="LLM Analysis for Reddit Tracker")
    p.add_argument("--limit",        type=int, default=999_999,
                   help="Max posts to process (default: all)")
    p.add_argument("--type",         choices=["image","text","link","gallery"],
                   help="Only process this post type")
    p.add_argument("--retry-failed", action="store_true",
                   help="Re-process posts that previously errored")
    p.add_argument("--status",       action="store_true",
                   help="Show pending/done counts and exit")
    args = p.parse_args()

    if args.status:
        counts = pending_count()
        done   = counts.pop("_done", 0)
        failed = counts.pop("_failed", 0)
        total_pending = sum(counts.values())
        print(f"\nDone    : {done:,}")
        print(f"Pending : {total_pending:,}  →  {counts}")
        print(f"Failed  : {failed:,}\n")
    else:
        run(args.limit, args.type, args.retry_failed)
