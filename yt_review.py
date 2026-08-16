#!/usr/bin/env python3
"""yt_review.py — 一條 command 由 YouTube URL 出深度摘要網頁 (文字 + 截圖)。

流程: yt-dlp (transcript/audio) → grok-pool 深度摘要 → 抽幀 → HTML。
用法: python3 yt_review.py <URL> [--out DIR] [--model grok-4.3] [--frames N]
依賴: yt-dlp (venv), ffmpeg, grok-pool :8001, cookies.txt (datacenter IP 用)。
"""
import argparse, base64, html, json, os, re, subprocess, sys, tempfile, time

CK = os.path.expanduser("~/.hermes/skills/youtube-music-downloader/cookies.txt")
GROK_KEY = "/home/ubuntu/grok-pool/.client-key"
GROK_URL = "http://127.0.0.1:8001/v1/chat/completions"

# ponytail: simple URL extraction, not a full URL validator
_URL_RE = re.compile(r"https?://[^\s\"'<>]+")


def _extract_url(text: str) -> str:
    """從可能含中文前綴的字串提取第一個 http(s) URL。"""
    m = _URL_RE.search(text)
    return m.group(0) if m else text


def _yt_env() -> dict:
    return dict(os.environ, PATH=os.path.expanduser("~/.deno/bin") + ":" + os.environ.get("PATH", ""))


def _yt_cmd(url: str) -> tuple[list[str], dict]:
    return ["yt-dlp", "--cookies", CK, "--remote-components", "ejs:github", url], _yt_env()


# ponytail: 2s/4s/8s backoff, add jitter if 429 persists
def _yt_run(cmd: list[str], env: dict, timeout: int = 120) -> subprocess.CompletedProcess:
    for attempt, delay in enumerate([0, 2, 4, 8], 1):
        if delay:
            time.sleep(delay)
        r = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=timeout)
        if r.returncode != 0 and "429" in r.stderr and attempt < 4:
            print(f"      ⚠️ yt-dlp 429 (attempt {attempt}), retry in {delay}s")
            continue
        return r
    return r  # last attempt, let caller handle error

# ---------- 1. yt-dlp: 攞 metadata + transcript ----------
def yt_meta(url):
    url = _extract_url(url)  # belt-and-suspenders: yt-dlp 要純 URL
    cmd, env = _yt_cmd(url)
    cmd += ["--skip-download", "--print", "%(title)s", "--print", "%(duration)s",
            "--print", "%(uploader)s", "--print", "%(id)s"]
    r = _yt_run(cmd, env, timeout=120)
    if r.returncode != 0:
        raise RuntimeError(f"yt-dlp meta failed: {r.stderr[-300:]}")
    lines = [l for l in r.stdout.splitlines() if l.strip()]
    return {"title": lines[0], "duration": int(lines[1]), "uploader": lines[2], "id": lines[3]}

def yt_transcript(url, workdir):
    if any(x in url for x in ['bilibili', 'b23.tv']):
        return None  # Bilibili 短鏈/長鏈字幕欄位多數空
    out = os.path.join(workdir, "subs")
    cmd, env = _yt_cmd(url)
    cmd += ["--skip-download", "--write-subs", "--write-auto-subs", "--sub-langs", "all",
            "--sub-format", "srt", "--output", out]
    r = _yt_run(cmd, env, timeout=180)
    srt = out + ".zh-HK.srt"
    for ext in [".zh-HK.srt", ".zh-CN.srt", ".zh-Hant.srt", ".zh-TW.srt", ".zh.srt", ".en.srt"]:
        if os.path.exists(out + ext):
            return parse_srt(out + ext)
    return None  # 冇字幕

def parse_srt(path):
    txt = open(path, encoding="utf-8", errors="ignore").read()
    blocks = re.split(r"\n\s*\n", txt)
    segs = []
    for b in blocks:
        lines = [l for l in b.splitlines() if l.strip()]
        if len(lines) < 2:
            continue
        # YouTube SRT 有編號行 (1, 2...)，時間戳可能喺第 1 或第 2 行
        tline = next((l for l in lines if "-->" in l), None)
        if not tline:
            continue
        m = re.search(r"(\d+):(\d+):(\d+)[,.](?:\d+)", tline)
        if not m:
            continue
        t = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + int(m.group(3))
        text = " ".join(l for l in lines if l != tline and not l.isdigit()).strip()
        segs.append({"start": t, "text": text})
    return segs

# ---------- 2. 轉錄: Gemini ASR (免費, 秒級) ----------
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")

def _transcribe_gemini(audio_path, language="zh"):
    """Gemini 音訊轉錄（免費 tier）。失敗/冇 key 就 None。"""
    if not GEMINI_API_KEY:
        return None
    try:
        from google import genai
        client = genai.Client(api_key=GEMINI_API_KEY)
        with open(audio_path, "rb") as f:
            data = f.read()
        resp = client.models.generate_content(
            model="gemini-2.5-flash",
            contents=[
                genai.types.Part.from_bytes(data=data, mime_type="audio/mp4"),
                "請將呢段音訊完整轉錄成繁體中文文字，保留說話內容，無需標點整理。",
            ],
        )
        text = (resp.text or "").strip()
        if not text:
            return None
        # 按句切段做 timestamps（Gemini 冇返回時間戳，用均分近似）
        total_ms = _audio_duration_ms(audio_path)
        sentences = [s.strip() for s in text.replace("\n", " ").split("。") if s.strip()]
        if not sentences:
            return [{"start": 0, "text": text}]
        step = total_ms / len(sentences)
        return [{"start": int(i * step / 1000), "text": s + "。"} for i, s in enumerate(sentences)]
    except Exception as e:
        print(f"      ⚠️ Gemini 轉錄失敗 ({type(e).__name__}: {str(e)[:80]}), 跳過轉錄")
        return None

def _audio_duration_ms(path):
    try:
        out = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                              "-of", "csv=p=0", path], capture_output=True, text=True, timeout=30)
        return int(float(out.stdout.strip()) * 1000)
    except Exception:
        return 0

def transcribe_audio(url, workdir):
    audio = os.path.join(workdir, "audio.m4a")
    cmd, env = _yt_cmd(url)
    cmd += ["-f", "bestaudio[ext=m4a]/bestaudio", "-o", audio]
    r = _yt_run(cmd, env, timeout=300)
    if r.returncode != 0 or not os.path.exists(audio):
        raise RuntimeError(f"audio download failed: {r.stderr[-200:]}")
    # 1) 先試 Gemini ASR（免費、快）
    segs = _transcribe_gemini(audio)
    if segs:
        return segs
    # 2) Gemini 冇 → 冇轉錄（whisper 已移除：太食 CPU）
    return []

# ---------- 3. grok-pool 深度摘要 (一般化 prompt) ----------
SUMMARY_TMPL = """你係專業影片內容撰稿人。以下係一條影片嘅語音轉錄 (字幕/Gemini 轉錄, 可能有少量誤差, 用常識修正)。影片類型不限 (評測/教學/訪談/紀錄/新聞等), 請根據實際內容寫一份**詳細、深度**嘅中文摘要, 目標係畀冇睇片嘅人完全理解。

影片資料: 標題「{title}」· 上傳者「{uploader}」· 長度 {duration} 秒

格式要求:
# {title}
## 影片主旨
一段完整論述 (3-5 句), 概括影片目的、內容同結論。
## 1. 第一個主題
一段**完整論述** (150-250 字), 唔好用 bullet。要有具體例子/數字/細節、講者觀點, 解釋「點解」同「對觀眾意味住乜」。
## 2. 第二個主題
... (6-8 個 section, 按影片實際內容自然分段, 唔好夾硬套)
## 總結
一段收尾 (3-5 句), 回顧最核心訊息。

寫作要求:
- 繁體中文, 書面語為主
- 引用具體數字/名詞, 唔好模糊
- 每段要有深度, 段落之間自然過渡
- 唔好發明轉錄冇嘅內容; 轉錄明顯斷裂處可標注「(轉錄不完整)」

轉錄全文:
{transcript_block}"""

KIMI_URL = "http://127.0.0.1:8006/v1/chat/completions"
KIMI_KEY = "sk-kimi2api"
TEAMO_URL = "https://api.teamorouter.com/v1/chat/completions"
TEAMO_KEY = "sk-teamo-3b1011566cb4254399f7de18e64743c8a6c30fdddb4f67a8"
TEAMO_MODEL = "deepseek-v4-flash"
TEAMO2_KEY = "sk-teamo-b18f661dbcf60b2a1a77b52b56cc67773c9942e58dfe24e1"
TEAMO2_MODEL = "deepseek-flash-free"

def _call_llm(url, key, model, prompt):
    import urllib.request
    body = json.dumps({"model": model,
                       "messages": [{"role": "user", "content": prompt}],
                       "max_tokens": 3000, "temperature": 0.3}).encode()
    req = urllib.request.Request(url, data=body,
                                 headers={"Content-Type": "application/json",
                                          "Authorization": "Bearer " + key})
    with urllib.request.urlopen(req, timeout=300) as r:
        return json.load(r)["choices"][0]["message"]["content"]

def summarize(title, uploader, duration, transcript, model):
    if transcript and transcript.strip():
        block = f"轉錄全文:\n{transcript[:6000]}"
    else:
        block = ("（本片冇字幕/轉錄。只根據「影片資料」同你對該主題嘅知識寫詳細中文摘要，"
                 "開頭註明「（冇字幕，基於標題及背景知識推斷）」；絕對唔好向用戶索取轉錄或"
                 "表示搵唔到資料。資料唔夠就寫特寫式導讀，涵蓋標題主題嘅背景、重點同影響。）")
    prompt = SUMMARY_TMPL.format(title=title, uploader=uploader, duration=duration,
                                 transcript_block=block)
    providers = [
        ("grok", GROK_URL, open(GROK_KEY).read().strip(), model),
        ("kimi-k2.6", KIMI_URL, KIMI_KEY, "kimi-k2.6"),
        ('teamo deepseek-v4-flash', TEAMO_URL, TEAMO_KEY, TEAMO_MODEL),
                ('teamo2 deepseek-flash-free', TEAMO_URL, TEAMO2_KEY, TEAMO2_MODEL),
    ]
    for name, url, key, mdl in providers:
        try:
            return _call_llm(url, key, mdl, prompt)
        except Exception as e:
            print(f"      ⚠️ {name}: {type(e).__name__}, fallback next")
    raise RuntimeError("All LLM providers failed")

# ---------- 4. 抽幀 ----------
def grab_frames(video, workdir, n=5):
    try:
        dur = float(subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                    "-of", "csv=p=0", video], capture_output=True, text=True,
                                   timeout=30).stdout.strip())
    except (ValueError, OSError):
        return []  # 抽唔到幀唔好搞到成個 job 失敗（摘要已經生成咗）
    shots = []
    for i in range(n):
        t = max(5, int(dur * (i + 0.5) / n))
        p = os.path.join(workdir, f"f{i+1}.jpg")
        subprocess.run(["ffmpeg", "-y", "-ss", str(t), "-i", video, "-frames:v", "1", "-q:v", "2", p],
                       capture_output=True)
        if os.path.exists(p):
            shots.append((p, t))
    return shots

# ---------- 5. HTML ----------
def build_html(title, uploader, url, md, shots, out_path):
    def b64(p):
        return "data:image/jpeg;base64," + base64.b64encode(open(p, "rb").read()).decode()

    def md2html(md_text):
        lines, out, in_list = md_text.splitlines(), [], False
        for line in lines:
            line = line.strip()
            if not line:
                if in_list: out.append("</ul>"); in_list = False
                continue
            m = re.match(r"^#{1,3}\s+(.*)", line)
            if m:
                if in_list: out.append("</ul>"); in_list = False
                lvl = len(m.group(0).split()[0]) - 1
                out.append(f"<h{lvl}>{html.escape(m.group(1))}</h{lvl}>")
                continue
            m = re.match(r"^[-*]\s+(.*)", line)
            if m:
                if not in_list: out.append("<ul>"); in_list = True
                out.append(f"<li>{html.escape(m.group(1))}</li>")
                continue
            if in_list: out.append("</ul>"); in_list = False
            out.append(f"<p>{html.escape(line)}</p>")
        if in_list: out.append("</ul>")
        return "\n".join(out)

    imgs = "\n".join(
        f'<figure><img src="{b64(p)}" alt="frame"><figcaption>影片截圖 ({t}s 附近)</figcaption></figure>'
        for p, t in shots)
    page = f"""<!DOCTYPE html>
<html lang="zh-HK"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{html.escape(title)} — 影片摘要</title>
<style>body{{font-family:-apple-system,"PingFang HK","Microsoft JhengHei",sans-serif;max-width:760px;margin:0 auto;padding:24px 16px;background:#fafafa;color:#222;line-height:1.7}}
h1{{font-size:1.5rem;border-bottom:2px solid #333;padding-bottom:8px}}h2{{font-size:1.2rem;margin-top:28px}}
ul{{padding-left:22px}}li{{margin:4px 0}}figure{{margin:18px 0}}img{{width:100%;border-radius:8px;border:1px solid #ddd}}
figcaption{{font-size:.85rem;color:#777;margin-top:4px}}.meta{{color:#888;font-size:.85rem}}</style></head><body>
{md2html(md)}
<p class="meta">來源: <a href="{html.escape(url)}">YouTube — {html.escape(uploader)}</a> · {len(shots)} 張截圖</p>
<hr><h2>影片截圖</h2>{imgs}</body></html>"""
    open(out_path, "w", encoding="utf-8").write(page)

# ---------- process_video() — library 入口 (worker.py 直接 import) ----------
def process_video(url, workdir=None, model="grok-4.3", frames=5):
    """完整 pipeline，返回 dict。worker.py 直接 call 呢個，唔用 subprocess。"""
    url = _extract_url(url)  # 去除可能嘅中文前綴
    workdir = workdir or tempfile.mkdtemp(prefix="yt_review_")
    os.makedirs(workdir, exist_ok=True)

    meta = yt_meta(url)
    segs = yt_transcript(url, workdir)
    if segs:
        transcript = " ".join(s["text"] for s in segs)
    else:
        segs = transcribe_audio(url, workdir)
        transcript = " ".join(s["text"] for s in segs)
    open(os.path.join(workdir, "transcript.txt"), "w", encoding="utf-8").write(transcript)

    md = summarize(meta["title"], meta["uploader"], meta["duration"], transcript, model)
    open(os.path.join(workdir, "summary.md"), "w", encoding="utf-8").write(md)

    env = _yt_env()
    vid = os.path.join(workdir, "vid.mp4")
    cmd, _ = _yt_cmd(url)
    cmd += ["-f", "bestvideo[height<=720][ext=mp4]/bestvideo[height<=720]", "-o", vid]
    r = _yt_run(cmd, env, timeout=300)
    shots = []
    if r.returncode == 0 and os.path.exists(vid):
        shots = grab_frames(vid, workdir, frames)

    out_path = os.path.join(workdir, "review.html")
    build_html(meta["title"], meta["uploader"], url, md, shots, out_path)

    return {
        "title": meta["title"],
        "channel": meta["uploader"],
        "summary": md,
        "summary_md": md,
        "review_html": out_path,
        "thumbnail_local": shots[0][0] if shots else None,
        "frames": [p for p, _ in shots],
        "workdir": workdir,
    }

# ---------- main ----------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("url")
    ap.add_argument("--out", default=None, help="輸出 HTML 路徑 (預設 <workdir>/review.html)")
    ap.add_argument("--model", default="grok-4.3")
    ap.add_argument("--frames", type=int, default=5)
    ap.add_argument("--workdir", default=None, help="暫存目錄 (預設 mktemp)")
    args = ap.parse_args()

    print(f"[yt_review] 處理: {args.url}")
    result = process_video(args.url, args.workdir, args.model, args.frames)
    out_path = args.out or result["review_html"]
    if args.out:
        import shutil
        shutil.copy(result["review_html"], args.out)
    print(f"✅ 完成: {out_path}")
    print(json.dumps({"title": result["title"], "channel": result["channel"],
                      "frames": len(result["frames"]), "summary_md": result["summary_md"]}, ensure_ascii=False))

if __name__ == "__main__":
    main()
