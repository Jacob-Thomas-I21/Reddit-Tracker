"""
Reddit Post Tracker — Data Pipeline Edition
============================================
• Arctic Shift for full 1-year backfill (no 1k cap)
• PRAW for live polling on cron
• SQLite storage — no LLM yet (ENABLE_LLM=false)
• Streamlit dashboard with treemap, heatmap, KPIs

Setup:
    pip install -r requirements.txt

Usage:
    python reddit_tracker.py --backfill       # fetch last 365 days
    python reddit_tracker.py --cron           # live polling on cron schedule
    python reddit_tracker.py --once           # single poll now
    python reddit_tracker.py --today          # poll all of today's posts
    streamlit run reddit_tracker.py -- --dashboard
"""

import argparse
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone, date

import praw
import requests
from croniter import croniter
from dotenv import load_dotenv

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────

DB_PATH       = os.getenv("DB_PATH", "reddit_tracker.db")
SUBREDDIT = os.getenv("SUBREDDIT", "")
POLL_LIMIT    = int(os.getenv("POLL_LIMIT", 100))
CRON_SCHEDULE = os.getenv("CRON_SCHEDULE", "*/15 * * * *")
BACKFILL_DAYS = int(os.getenv("BACKFILL_DAYS", 365))
ENABLE_LLM    = os.getenv("ENABLE_LLM", "false").lower() == "true"

REDDIT_CLIENT_ID     = os.getenv("REDDIT_CLIENT_ID", "")
REDDIT_CLIENT_SECRET = os.getenv("REDDIT_CLIENT_SECRET", "")
REDDIT_USER_AGENT    = os.getenv("REDDIT_USER_AGENT", "RedditTracker/1.0")

IMAGE_EXTS = (".jpg", ".jpeg", ".png", ".gif", ".webp")
ARCTIC_URL = "https://arctic-shift.photon-reddit.com/api/posts/search"

# ── Database ──────────────────────────────────────────────────────────────────

def get_con():
    return sqlite3.connect(DB_PATH)

def init_db():
    con = get_con()
    con.executescript("""
        CREATE TABLE IF NOT EXISTS posts (
            id            TEXT PRIMARY KEY,
            subreddit     TEXT,
            author        TEXT,
            title         TEXT,
            post_type     TEXT,
            url           TEXT,
            score         INTEGER,
            upvote_ratio  REAL,
            num_comments  INTEGER,
            created_utc   REAL,
            fetched_at    TEXT,
            flair         TEXT,
            is_nsfw       INTEGER,
            caption       TEXT,
            topics        TEXT,
            llm_model     TEXT,
            llm_done      INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS poll_log (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            subreddit   TEXT,
            polled_at   TEXT,
            new_posts   INTEGER,
            source      TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_author  ON posts(author);
        CREATE INDEX IF NOT EXISTS idx_created ON posts(created_utc);
        CREATE INDEX IF NOT EXISTS idx_sub     ON posts(subreddit);
        CREATE INDEX IF NOT EXISTS idx_type    ON posts(post_type);
    """)
    con.commit()
    con.close()

def upsert_post(row: dict):
    con = get_con()
    con.execute("""
        INSERT OR IGNORE INTO posts
            (id, subreddit, author, title, post_type, url, score,
             upvote_ratio, num_comments, created_utc, fetched_at,
             flair, is_nsfw, llm_done)
        VALUES
            (:id,:subreddit,:author,:title,:post_type,:url,:score,
             :upvote_ratio,:num_comments,:created_utc,:fetched_at,
             :flair,:is_nsfw, 0)
    """, row)
    con.commit()
    con.close()

def already_seen(post_id: str) -> bool:
    con = get_con()
    row = con.execute("SELECT 1 FROM posts WHERE id=?", (post_id,)).fetchone()
    con.close()
    return row is not None

def log_poll(subreddit: str, new_posts: int, source: str = "praw"):
    con = get_con()
    con.execute(
        "INSERT INTO poll_log (subreddit, polled_at, new_posts, source) VALUES (?,?,?,?)",
        (subreddit, datetime.utcnow().isoformat(), new_posts, source),
    )
    con.commit()
    con.close()

# ── Post helpers ──────────────────────────────────────────────────────────────

def classify_url(url: str, is_self: bool) -> str:
    if is_self:
        return "text"
    url_l = url.lower()
    if "reddit.com/gallery" in url_l or "gallery" in url_l:
        return "gallery"
    if any(url_l.endswith(e) for e in IMAGE_EXTS) or "i.redd.it" in url_l or "imgur.com" in url_l:
        return "image"
    return "link"

def make_row(d: dict, subreddit: str) -> dict:
    url     = d.get("url") or d.get("full_link") or ""
    is_self = bool(d.get("is_self", False))
    return {
        "id":           d.get("id", ""),
        "subreddit":    subreddit,
        "author":       str(d.get("author") or "[deleted]"),
        "title":        (d.get("title") or "")[:500],
        "post_type":    classify_url(url, is_self),
        "url":          url,
        "score":        int(d.get("score") or 0),
        "upvote_ratio": float(d.get("upvote_ratio") or 0),
        "num_comments": int(d.get("num_comments") or 0),
        "created_utc":  float(d.get("created_utc") or 0),
        "fetched_at":   datetime.utcnow().isoformat(),
        "flair":        d.get("link_flair_text") or d.get("flair") or "",
        "is_nsfw":      int(bool(d.get("over_18") or d.get("is_nsfw", False))),
    }

# ── Arctic Shift backfill ─────────────────────────────────────────────────────

def backfill(subreddit: str, days: int = BACKFILL_DAYS):
    now       = datetime.now(timezone.utc)
    after_dt  = now - timedelta(days=days)
    after_ts  = int(after_dt.timestamp())
    before_ts = int(now.timestamp())
    total     = 0
    after     = after_ts

    print(f"\n📦 Backfilling r/{subreddit} via Arctic Shift")
    print(f"   From : {after_dt.strftime('%Y-%m-%d')}")
    print(f"   To   : {now.strftime('%Y-%m-%d')}\n")

    while after < before_ts:
        params = {
            "subreddit": subreddit,
            "after":     after,
            "before":    before_ts,
            "limit":     100,
            "sort":      "asc",
        }
        try:
            resp = requests.get(ARCTIC_URL, params=params, timeout=30)
            resp.raise_for_status()
            data = resp.json().get("data", [])
        except Exception as e:
            print(f"  ⚠ Arctic Shift error: {e}. Retrying in 10s …")
            time.sleep(10)
            continue

        if not data:
            break

        new = 0
        for d in data:
            if not already_seen(d["id"]):
                upsert_post(make_row(d, subreddit))
                new += 1

        total += new
        after  = int(data[-1]["created_utc"]) + 1
        pct    = min(100, int((after - after_ts) / max(before_ts - after_ts, 1) * 100))
        print(f"  [{pct:3d}%] {total:,} new posts stored … "
              f"(up to {datetime.utcfromtimestamp(after).strftime('%Y-%m-%d')})")
        time.sleep(0.5)

    log_poll(subreddit, total, source="arctic_shift")
    print(f"\n✅ Backfill complete — {total:,} new posts stored.\n")

# ── Live polling via PRAW ─────────────────────────────────────────────────────

def get_reddit():
    return praw.Reddit(
        client_id=REDDIT_CLIENT_ID,
        client_secret=REDDIT_CLIENT_SECRET,
        user_agent=REDDIT_USER_AGENT,
        ratelimit_seconds=5,
    )

def poll(subreddit: str, limit: int = POLL_LIMIT):
    print(f"\n[{datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')}] Polling r/{subreddit} …")
    reddit = get_reddit()
    new    = 0
    for s in reddit.subreddit(subreddit).new(limit=limit):
        if already_seen(s.id):
            continue
        row = make_row({
            "id":              s.id,
            "author":          str(s.author),
            "title":           s.title,
            "url":             s.url,
            "is_self":         s.is_self,
            "score":           s.score,
            "upvote_ratio":    s.upvote_ratio,
            "num_comments":    s.num_comments,
            "created_utc":     s.created_utc,
            "link_flair_text": getattr(s, "link_flair_text", ""),
            "over_18":         s.over_18,
        }, subreddit)
        upsert_post(row)
        print(f"  + [{row['post_type']}] {row['author']} — {row['title'][:60]}")
        new += 1
    log_poll(subreddit, new, source="praw")
    print(f"  Done — {new} new posts.")

# ── Poll Today ────────────────────────────────────────────────────────────────

def poll_today(subreddit: str):
    """Fetch all of today's posts via Arctic Shift + PRAW top-up."""
    today_start = datetime.combine(date.today(), datetime.min.time()).replace(tzinfo=timezone.utc)
    today_ts    = int(today_start.timestamp())
    now         = int(datetime.now(timezone.utc).timestamp())
    after       = today_ts
    total       = 0

    print(f"\n[{datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')}] Fetching ALL of today's posts for r/{subreddit} …")

    # Arctic Shift sweep for today
    while after < now:
        params = {"subreddit": subreddit, "after": after,
                  "before": now, "limit": 100, "sort": "asc"}
        try:
            resp = requests.get(ARCTIC_URL, params=params, timeout=30)
            resp.raise_for_status()
            data = resp.json().get("data", [])
        except Exception as e:
            print(f"  ⚠ Error: {e}")
            break
        if not data:
            break
        for d in data:
            if not already_seen(d["id"]):
                upsert_post(make_row(d, subreddit))
                total += 1
        after = int(data[-1]["created_utc"]) + 1
        time.sleep(0.5)

    # PRAW top-up for very recent posts not yet indexed by Arctic Shift
    reddit = get_reddit()
    for s in reddit.subreddit(subreddit).new(limit=100):
        if s.created_utc >= today_ts and not already_seen(s.id):
            upsert_post(make_row({
                "id": s.id, "author": str(s.author), "title": s.title,
                "url": s.url, "is_self": s.is_self, "score": s.score,
                "upvote_ratio": s.upvote_ratio, "num_comments": s.num_comments,
                "created_utc": s.created_utc,
                "link_flair_text": getattr(s, "link_flair_text", ""),
                "over_18": s.over_18,
            }, subreddit))
            total += 1

    log_poll(subreddit, total, source="today_poll")
    print(f"  ✅ Done — {total} new posts from today stored.\n")

# ── Cron ──────────────────────────────────────────────────────────────────────

def run_cron(subreddit: str):
    cron = croniter(CRON_SCHEDULE, datetime.utcnow())
    print(f"🕒 Cron: '{CRON_SCHEDULE}' — tracking r/{subreddit}. Ctrl+C to stop.\n")
    poll(subreddit)
    while True:
        nxt  = cron.get_next(datetime)
        wait = (nxt - datetime.utcnow()).total_seconds()
        print(f"  Next poll at {nxt.strftime('%H:%M:%S')} UTC ({int(wait)}s)")
        time.sleep(max(wait, 0))
        poll(subreddit)

# ── Streamlit Dashboard ───────────────────────────────────────────────────────

def run_dashboard():
    import streamlit as st
    import pandas as pd
    import plotly.express as px
    import plotly.graph_objects as go
    import numpy as np
    from scipy import stats as scipy_stats

    st.set_page_config(page_title=f"r/{SUBREDDIT} Tracker",
                       layout="wide", page_icon="📊")
    st.title(f"📊 r/{SUBREDDIT} — Post Tracker")

    # ── Load data ─────────────────────────────────────────────────────────────
    con = sqlite3.connect(DB_PATH)
    df  = pd.read_sql("SELECT * FROM posts ORDER BY created_utc DESC", con)
    pl  = pd.read_sql("SELECT * FROM poll_log ORDER BY polled_at DESC LIMIT 100", con)
    con.close()

    if df.empty:
        st.warning("No data yet. Run `python reddit_tracker.py --backfill` first.")
        return

    df["created_dt"] = pd.to_datetime(df["created_utc"], unit="s")
    df["date"]       = df["created_dt"].dt.date
    df["week"]       = df["created_dt"].dt.to_period("W").apply(lambda p: str(p.start_time.date()))
    df["month"]      = df["created_dt"].dt.to_period("M").apply(str)
    df["hour"]       = df["created_dt"].dt.hour
    df["dow"]        = df["created_dt"].dt.day_name()

    today     = date.today()
    yesterday = today - timedelta(days=1)

    # ── Sidebar filters ───────────────────────────────────────────────────────
    st.sidebar.header("⚙️ Filters")
    min_d = df["date"].min()
    max_d = df["date"].max()
    dr    = st.sidebar.date_input("Date range", value=(min_d, max_d),
                                   min_value=min_d, max_value=max_d)
    type_f    = st.sidebar.multiselect("Post type",
                                        sorted(df["post_type"].unique()),
                                        default=list(df["post_type"].unique()))
    min_score = st.sidebar.slider("Min score", 0, int(df["score"].max()), 0)
    top_n     = st.sidebar.slider("Top N authors (charts)", 10, 50, 20)

    fdf = df.copy()
    if len(dr) == 2:
        fdf = fdf[(fdf["date"] >= dr[0]) & (fdf["date"] <= dr[1])]
    if type_f:
        fdf = fdf[fdf["post_type"].isin(type_f)]
    fdf = fdf[fdf["score"] >= min_score]

    # ── KPI strip ─────────────────────────────────────────────────────────────
    k1, k2, k3, k4, k5, k6 = st.columns(6)
    k1.metric("📄 Total Posts",    f"{len(fdf):,}")
    k2.metric("👤 Unique Authors", f"{fdf['author'].nunique():,}")
    k3.metric("🖼️ Image Posts",    f"{(fdf['post_type']=='image').sum():,}")
    k4.metric("⬆️ Avg Score",      f"{fdf['score'].mean():.1f}")
    k5.metric("💬 Avg Comments",   f"{fdf['num_comments'].mean():.1f}")
    k6.metric("🏆 Top Author",
              fdf["author"].value_counts().idxmax() if not fdf.empty else "—")

    st.divider()

    # ── ROW 1: Treemap + Ranked bar ───────────────────────────────────────────
    r1a, r1b = st.columns([1.4, 1])

    with r1a:
        st.subheader("🌳 Posts by Author — Treemap")
        top_tm = (fdf[fdf["author"] != "[deleted]"]
                  ["author"].value_counts().head(60).reset_index())
        top_tm.columns = ["author", "posts"]
        top_tm["avg_score"] = top_tm["author"].map(
            fdf.groupby("author")["score"].mean().round(1))
        fig_tree = px.treemap(
            top_tm, path=["author"], values="posts",
            color="posts", color_continuous_scale="Blues",
            custom_data=["avg_score"],
        )
        fig_tree.update_traces(
            texttemplate="<b>%{label}</b><br>%{value} posts",
            hovertemplate="<b>%{label}</b><br>Posts: %{value}<br>Avg score: %{customdata[0]}<extra></extra>",
        )
        fig_tree.update_layout(margin=dict(t=5, l=0, r=0, b=0),
                               height=440, coloraxis_showscale=False)
        st.plotly_chart(fig_tree, use_container_width=True)

    with r1b:
        st.subheader(f"🏅 Top {top_n} Authors")
        top_bar = (fdf[fdf["author"] != "[deleted]"]
                   ["author"].value_counts().head(top_n).reset_index())
        top_bar.columns = ["author", "posts"]
        fig_bar = px.bar(top_bar, x="posts", y="author", orientation="h",
                         color="posts", color_continuous_scale="Purples", text="posts")
        fig_bar.update_traces(textposition="outside")
        fig_bar.update_layout(yaxis={"categoryorder": "total ascending"},
                              showlegend=False, height=440,
                              margin=dict(l=0, r=40, t=5, b=0),
                              coloraxis_showscale=False)
        st.plotly_chart(fig_bar, use_container_width=True)

    # ── ROW 2: Timeline + Post type ───────────────────────────────────────────
    r2a, r2b = st.columns([2, 1])

    with r2a:
        st.subheader("📅 Posts Per Week")
        weekly = fdf.groupby(["week", "post_type"]).size().reset_index(name="count")
        fig_area = px.area(weekly, x="week", y="count", color="post_type",
                           color_discrete_sequence=px.colors.qualitative.Set2)
        fig_area.update_layout(height=300, margin=dict(t=5),
                               legend=dict(orientation="h", y=1.1))
        st.plotly_chart(fig_area, use_container_width=True)

    with r2b:
        st.subheader("🍩 Post Type Split")
        tc = fdf["post_type"].value_counts().reset_index()
        tc.columns = ["type", "count"]
        fig_donut = px.pie(tc, names="type", values="count", hole=0.5,
                           color_discrete_sequence=px.colors.qualitative.Pastel)
        fig_donut.update_layout(height=300, margin=dict(t=5),
                                legend=dict(orientation="h", y=-0.1))
        st.plotly_chart(fig_donut, use_container_width=True)

    # ── Bell Curve ────────────────────────────────────────────────────────────
    st.divider()
    st.subheader("🔔 Posts per Author — Distribution & Bell Curve")

    author_counts = (fdf[fdf["author"] != "[deleted]"]
                     .groupby("author").size().reset_index(name="post_count"))
    x_data        = author_counts["post_count"].values
    mu, sigma     = x_data.mean(), x_data.std()
    skew          = scipy_stats.skew(x_data)
    kurt          = scipy_stats.kurtosis(x_data)

    hist_vals, bin_edges = np.histogram(x_data, bins=40, density=True)
    bin_centres          = (bin_edges[:-1] + bin_edges[1:]) / 2
    x_curve              = np.linspace(x_data.min(), x_data.max(), 300)
    y_curve              = scipy_stats.norm.pdf(x_curve, mu, sigma)

    fig_bell = go.Figure()
    fig_bell.add_trace(go.Bar(x=bin_centres, y=hist_vals,
                              name="Actual distribution",
                              marker_color="rgba(123,104,238,0.5)",
                              marker_line_color="rgba(123,104,238,0.9)",
                              marker_line_width=1))
    fig_bell.add_trace(go.Scatter(x=x_curve, y=y_curve, mode="lines",
                                  name="Normal curve",
                                  line=dict(color="#E74C3C", width=3)))
    fig_bell.add_vline(x=mu, line_dash="dash", line_color="#2ECC71", line_width=2,
                       annotation_text=f"Mean: {mu:.1f}", annotation_position="top right")
    fig_bell.add_vrect(x0=max(mu - sigma, 0), x1=mu + sigma,
                       fillcolor="rgba(46,204,113,0.08)", line_width=0,
                       annotation_text="±1σ (68%)", annotation_position="top left")
    fig_bell.update_layout(height=380, margin=dict(t=20, b=40),
                           xaxis_title="Posts per author", yaxis_title="Density",
                           legend=dict(orientation="h", y=1.08), bargap=0.05)
    st.plotly_chart(fig_bell, use_container_width=True)

    bc1, bc2, bc3, bc4 = st.columns(4)
    bc1.metric("Mean posts/author", f"{mu:.1f}")
    bc2.metric("Std deviation (σ)", f"{sigma:.1f}")
    bc3.metric("Skewness",          f"{skew:.2f}")
    bc4.metric("Excess kurtosis",   f"{kurt:.2f}")

    if abs(skew) < 0.5:
        shape = "✅ **Fairly even** — authors post at similar rates."
    elif skew > 1.5:
        shape = "⚠️ **Heavily right-skewed** — a small number of power users dominate posting."
    elif skew > 0.5:
        shape = "📊 **Moderately right-skewed** — most authors post occasionally, a few post a lot."
    else:
        shape = "📊 **Left-skewed** — most authors are prolific, few are occasional."
    st.markdown(f"> {shape}  \n> Skewness `{skew:.2f}` — kurtosis `{kurt:.2f}` (normal = 0 / 0)")

    # ── ROW 3: Heatmap + Score dist ───────────────────────────────────────────
    st.divider()
    r3a, r3b = st.columns(2)

    with r3a:
        st.subheader("🗓️ Posting Activity — Hour × Day")
        day_order = ["Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","Sunday"]
        heat = fdf.groupby(["dow", "hour"]).size().reset_index(name="count")
        hp   = heat.pivot(index="dow", columns="hour", values="count").fillna(0).reindex(day_order)
        fig_heat = go.Figure(go.Heatmap(
            z=hp.values, x=list(range(24)), y=day_order, colorscale="YlOrRd",
            hovertemplate="Day: %{y}<br>Hour: %{x}:00 UTC<br>Posts: %{z}<extra></extra>",
        ))
        fig_heat.update_layout(height=300, margin=dict(t=5),
                               xaxis_title="Hour (UTC)", yaxis_title="")
        st.plotly_chart(fig_heat, use_container_width=True)

    with r3b:
        st.subheader("📈 Score Distribution")
        fig_hist = px.histogram(
            fdf[fdf["score"] < fdf["score"].quantile(0.99)],
            x="score", nbins=50, color_discrete_sequence=["#F4A261"])
        fig_hist.update_layout(height=300, margin=dict(t=5))
        st.plotly_chart(fig_hist, use_container_width=True)

    # ── ROW 4: Monthly trend + Top scored ─────────────────────────────────────
    r4a, r4b = st.columns(2)

    with r4a:
        st.subheader("📆 Monthly Post Volume")
        monthly = fdf.groupby("month").size().reset_index(name="count")
        fig_mo  = px.bar(monthly, x="month", y="count",
                         color="count", color_continuous_scale="Teal", text="count")
        fig_mo.update_traces(textposition="outside")
        fig_mo.update_layout(height=300, margin=dict(t=5),
                             showlegend=False, coloraxis_showscale=False)
        st.plotly_chart(fig_mo, use_container_width=True)

    with r4b:
        st.subheader("🥇 Top 10 Posts by Score")
        top_posts = fdf.nlargest(10, "score")[["author","title","score","num_comments","post_type"]]
        st.dataframe(top_posts, use_container_width=True, hide_index=True,
                     column_config={"title": st.column_config.TextColumn(width="large")})

    # ── Posts table ───────────────────────────────────────────────────────────
    st.divider()
    st.subheader("📋 All Posts")
    show = ["author","title","post_type","score","upvote_ratio",
            "num_comments","flair","created_dt","url"]
    st.dataframe(
        fdf[show].rename(columns={"created_dt": "posted_at"}),
        use_container_width=True, hide_index=True,
        column_config={
            "title": st.column_config.TextColumn(width="large"),
            "url":   st.column_config.LinkColumn("url"),
        },
    )

    # ── Overall Posts — Before vs Last 3 Months ──────────────────────────────
    st.divider()
    st.subheader("📊 Overall Posts — Before vs Last 3 Months")

    cutoff_all     = date.today() - timedelta(days=90)
    df_recent_all  = df[df["date"] >= cutoff_all]
    df_before_all  = df[df["date"] <  cutoff_all]

    recent_all_counts = (
        df_recent_all[df_recent_all["author"] != "[deleted]"]
        ["author"].value_counts().reset_index()
    )
    recent_all_counts.columns = ["author", "Last 3 Months"]

    before_all_counts = (
        df_before_all[df_before_all["author"] != "[deleted]"]
        ["author"].value_counts().reset_index()
    )
    before_all_counts.columns = ["author", "Before Last 3 Months"]

    period_all = pd.merge(recent_all_counts, before_all_counts, on="author", how="outer").fillna(0)
    period_all["Last 3 Months"]        = period_all["Last 3 Months"].astype(int)
    period_all["Before Last 3 Months"] = period_all["Before Last 3 Months"].astype(int)
    period_all["total"] = period_all["Last 3 Months"] + period_all["Before Last 3 Months"]
    period_all = period_all.sort_values("total", ascending=False).head(20)

    fig_period_all = go.Figure()
    fig_period_all.add_trace(go.Bar(
        name="Before Last 3 Months",
        x=period_all["author"],
        y=period_all["Before Last 3 Months"],
        marker_color="#95A5A6",
        text=period_all["Before Last 3 Months"],
        textposition="outside",
    ))
    fig_period_all.add_trace(go.Bar(
        name="Last 3 Months",
        x=period_all["author"],
        y=period_all["Last 3 Months"],
        marker_color="#3498DB",
        text=period_all["Last 3 Months"],
        textposition="outside",
    ))
    fig_period_all.update_layout(
        barmode="group",
        height=420,
        margin=dict(t=10, b=80),
        xaxis_tickangle=-35,
        xaxis_title="Author",
        yaxis_title="Posts",
        legend=dict(orientation="h", y=1.08),
    )
    st.plotly_chart(fig_period_all, use_container_width=True)

    oa1, oa2, oa3, oa4 = st.columns(4)
    oa1.metric("Overall Posts — Last 3 Months",  f"{len(df_recent_all):,}")
    oa2.metric("Overall Posts — Before That",     f"{len(df_before_all):,}")
    oa3.metric("Authors — Last 3 Months",         f"{df_recent_all['author'].nunique():,}")
    oa4.metric("Authors — Before That",           f"{df_before_all['author'].nunique():,}")

    # ── TODAY vs CUMULATIVE TILL YESTERDAY ────────────────────────────────────
    st.divider()
    st.subheader("📅 Today's Posts vs Cumulative Till Yesterday — Per Author")

    # Split the full unfiltered df so date filters don't affect this section
    df_till_yest = df[df["date"] <= yesterday]   # everything up to & including yesterday
    df_today     = df[df["date"] == today]        # only today

    till_yest_counts = (
        df_till_yest[df_till_yest["author"] != "[deleted]"]
        .groupby("author").size().reset_index(name="Till Yesterday")
    )
    today_counts = (
        df_today[df_today["author"] != "[deleted]"]
        .groupby("author").size().reset_index(name="Today")
    )

    # Only show authors who posted TODAY — compare their today vs their all-time-till-yesterday
    if df_today.empty:
        st.info("No posts found for today yet. Run `python reddit_tracker.py --today` first.")
    else:
        merged = pd.merge(today_counts, till_yest_counts, on="author", how="left").fillna(0)
        merged["Till Yesterday"] = merged["Till Yesterday"].astype(int)
        merged["Today"]          = merged["Today"].astype(int)
        merged = merged.sort_values("Today", ascending=False).head(30)

        fig_cmp = go.Figure()
        fig_cmp.add_trace(go.Bar(
            name="Till Yesterday (cumulative)",
            x=merged["author"],
            y=merged["Till Yesterday"],
            marker_color="#3498DB",
            text=merged["Till Yesterday"],
            textposition="outside",
        ))
        fig_cmp.add_trace(go.Bar(
            name="Today",
            x=merged["author"],
            y=merged["Today"],
            marker_color="#2ECC71",
            text=merged["Today"],
            textposition="outside",
        ))
        fig_cmp.update_layout(
            barmode="group",
            height=440,
            margin=dict(t=10, b=80),
            xaxis_tickangle=-35,
            xaxis_title="Author",
            yaxis_title="Posts",
            legend=dict(orientation="h", y=1.08),
        )
        st.plotly_chart(fig_cmp, use_container_width=True)

        # KPI strip
        tv1, tv2, tv3, tv4 = st.columns(4)
        tv1.metric("Posts Today",             len(df_today),
                   delta=f"{len(df_today) - len(df_till_yest):+,} vs total till yesterday")
        tv2.metric("Total Posts Till Yesterday", f"{len(df_till_yest):,}")
        tv3.metric("Authors Posting Today",   df_today["author"].nunique())
        tv4.metric("New Authors Today",
                   len(set(df_today["author"]) - set(df_till_yest["author"])))

        # Side-by-side tables
        ta, tb = st.columns(2)
        with ta:
            st.markdown(f"**🔵 Cumulative till {yesterday}**")
            st.dataframe(
                till_yest_counts.sort_values("Till Yesterday", ascending=False).head(20),
                use_container_width=True, hide_index=True,
            )
        with tb:
            st.markdown(f"**🟢 Today ({today})**")
            st.dataframe(
                today_counts.sort_values("Today", ascending=False).head(20),
                use_container_width=True, hide_index=True,
            )


# ── Entry Point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Reddit Post Tracker")
    p.add_argument("--sub",       default=SUBREDDIT)
    p.add_argument("--backfill",  action="store_true", help="Fetch last BACKFILL_DAYS days")
    p.add_argument("--cron",      action="store_true", help="Run on CRON_SCHEDULE forever")
    p.add_argument("--once",      action="store_true", help="Single poll now")
    p.add_argument("--today",     action="store_true", help="Poll all of today's posts now")
    p.add_argument("--dashboard", action="store_true", help="Streamlit dashboard")
    args = p.parse_args()

    init_db()

    if args.dashboard:
        run_dashboard()
    elif args.backfill:
        backfill(args.sub)
    elif args.cron:
        run_cron(args.sub)
    elif args.today:
        poll_today(args.sub)
    elif args.once:
        poll(args.sub)
    else:
        p.print_help()
