#!/usr/bin/env python3
"""furnacedb 学习文档服务器（零依赖，仅标准库）.

把仓库里的 .md 文件渲染成优雅的 HTML，方便在浏览器里学习。

用法：
    python3 scripts/serve-docs.py [--port 8000] [--dir .] [--open]

特性：
  - `/` 首页：学习指南 + 四大文档库入口 + 统计
  - 目录页：子目录与 .md 文件列表（自动提取首个标题）
  - `*.md`：渲染为 HTML（标题锚点、目录 TOC、代码复制、暗夜模式）
  - `*.md?raw=1`：看源码；其它文本文件（.zig/.sh 等）按纯文本展示源码
  - 仅服务仓库目录内部，防路径穿越
"""
import argparse
import html
import mimetypes
import os
import re
import urllib.parse
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ---------------------------------------------------------------- 迷你 Markdown

VOID_CTX = "\x00"


def _esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _inline(md):
    """行内格式：代码 > 转义 > 图片 > 链接 > 粗斜体 > 删除线."""
    codes = []

    def stash(m):
        codes.append(m.group(1))
        return f"{VOID_CTX}{len(codes) - 1}{VOID_CTX}"

    md = re.sub(r"`([^`\n]+)`", stash, md)
    md = _esc(md)
    md = re.sub(r'!\[([^\]]*)\]\(([^)\s]+)(?:\s+"[^"]*")?\)', r'<img alt="\1" src="\2">', md)
    md = re.sub(r'\[([^\]]+)\]\(([^)\s]+)(?:\s+"[^"]*")?\)', r'<a href="\2">\1</a>', md)
    md = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", md)
    md = re.sub(r"(?<!\w)\*([^*\n]+)\*(?!\w)", r"<em>\1</em>", md)
    md = re.sub(r"~~([^~]+)~~", r"<del>\1</del>", md)
    for i, c in enumerate(codes):
        md = md.replace(f"{VOID_CTX}{i}{VOID_CTX}", f"<code>{_esc(c)}</code>")
    return md


def _slug(text):
    t = re.sub(r"<[^>]+>", "", text).strip().lower()
    t = re.sub(r"[\"'“”‘’（）()\[\]【】]", "", t)
    t = re.sub(r"\s+", "-", t)
    return urllib.parse.quote(t, safe="-")


def _is_delim(line):
    cells = [c.strip() for c in line.strip().strip("|").split("|")]
    return bool(cells) and all(re.fullmatch(r":?-{1,}:?", c) for c in cells)


def _split_row(line):
    return [c.strip() for c in line.strip().strip("|").split("|")]


class Doc:
    def __init__(self):
        self.toc = []  # (level, anchor, text)
        self.out = []


def _blocks(lines, doc, in_quote=False):
    i, n = 0, len(lines)
    while i < n:
        line = lines[i]
        s = line.strip()
        if not s:
            i += 1
            continue
        # 代码围栏
        m = re.match(r"^\s*(`{3,}|~{3,})\s*(\S*)\s*$", line)
        if m:
            fence, lang = m.group(1)[0] * 3, m.group(2)
            buf = []
            i += 1
            while i < n and not re.match(r"^\s*" + re.escape(fence[0]) + r"{3,}\s*$", lines[i]):
                buf.append(lines[i].rstrip("\n"))
                i += 1
            i += 1  # 吃掉结尾围栏
            code = _esc("\n".join(buf))
            cls = f' class="language-{html.escape(lang)}"' if lang else ""
            doc.out.append(f"<pre><code{cls}>{code}\n</code></pre>")
            continue
        # HTML 块透传（details / div 等单行或连续行）
        if s.startswith("<"):
            buf = []
            while i < n and lines[i].strip().startswith("<"):
                buf.append(lines[i].rstrip("\n"))
                i += 1
            doc.out.append("\n".join(buf))
            continue
        # 标题
        m = re.match(r"^(#{1,6})\s+(.*?)\s*#*\s*$", s)
        if m:
            lv, text = len(m.group(1)), _inline(m.group(2))
            a = _slug(m.group(2)) or f"sec-{len(doc.toc)}"
            if lv in (2, 3):
                doc.toc.append((lv, a, re.sub(r"<[^>]+>", "", text)))
            doc.out.append(f"<h{lv} id=\"{a}\">{text}</h{lv}>")
            i += 1
            continue
        # 分隔线
        if re.fullmatch(r"(---|\*\*\*|___)\s*", s):
            doc.out.append("<hr>")
            i += 1
            continue
        # 表格
        if "|" in line and i + 1 < n and _is_delim(lines[i + 1]):
            head = _split_row(line)
            aligns = []
            for c in _split_row(lines[i + 1]):
                aligns.append("center" if c.startswith(":") and c.endswith(":")
                              else "right" if c.endswith(":") else "left")
            rows = []
            i += 2
            while i < n and "|" in lines[i] and lines[i].strip():
                rows.append(_split_row(lines[i]))
                i += 1
            th = "".join(f'<th style="text-align:{a}">{_inline(c)}</th>'
                         for c, a in zip(head, aligns))
            trs = "".join("<tr>" + "".join(
                f'<td style="text-align:{aligns[k] if k < len(aligns) else "left"}">'
                f"{_inline(c)}</td>" for k, c in enumerate(r)) + "</tr>" for r in rows)
            doc.out.append(f"<table><thead><tr>{th}</tr></thead><tbody>{trs}</tbody></table>")
            continue
        # 引用块
        if s.startswith(">"):
            buf = []
            while i < n and (lines[i].strip().startswith(">") or not lines[i].strip()):
                buf.append(re.sub(r"^\s?>\s?", "", lines[i].rstrip("\n")))
                i += 1
            sub = Doc()
            _blocks(buf, sub, in_quote=True)
            doc.toc.extend(sub.toc)
            doc.out.append("<blockquote>" + "".join(sub.out) + "</blockquote>")
            continue
        # 列表
        m = re.match(r"^(\s*)([-*+]|\d+[.)])\s+(.*)$", line)
        if m:
            items, i = _parse_list(lines, i)
            doc.out.append(items)
            continue
        # 普通段落（连续行合并）
        buf = [s]
        i += 1
        while (i < n and lines[i].strip() and not lines[i].strip().startswith(("#", "<", ">", "|", "```", "~~~", "---", "***", "___"))
               and not re.match(r"^(\s*)([-*+]|\d+[.)])\s+", lines[i])):
            if i + 1 < len(lines) and "|" in lines[i] and _is_delim(lines[i + 1]):
                break
            buf.append(lines[i].strip())
            i += 1
        doc.out.append(f"<p>{_inline(' '.join(buf))}</p>")
    return doc


def _parse_list(lines, i):
    """解析（可嵌套）列表，返回 (html, next_i)."""
    n = len(lines)
    root_tag, root_indent = None, None
    parts = []
    while i < n:
        m = re.match(r"^(\s*)([-*+]|\d+[.)])\s+(.*)$", lines[i])
        if not m:
            break
        indent = len(m.group(1).replace("\t", "    "))
        ordered = bool(re.match(r"\d", m.group(2)))
        tag = "ol" if ordered else "ul"
        if root_tag is None:
            root_tag, root_indent = tag, indent
        if indent < root_indent or (indent == root_indent and tag != root_tag):
            break
        if indent > root_indent:
            sub, i = _parse_list(lines, i)
            parts.append(sub)
            continue
        content = m.group(3)
        i += 1
        # 任务列表
        tm = re.match(r"^\[([ xX])\]\s+(.*)$", content)
        if tm:
            checked = " checked disabled" if tm.group(1).lower() == "x" else " disabled"
            parts.append(f'<li class="task"><input type="checkbox"{checked}> {_inline(tm.group(2))}</li>')
            continue
        # 后续缩进行归属本项
        extra = []
        while i < n and lines[i].strip() and not re.match(r"^(\s*)([-*+]|\d+[.)])\s+", lines[i]) \
                and not lines[i].strip().startswith(("#", "<", ">", "```", "~~~")) \
                and not ("|" in lines[i] and i + 1 < n and _is_delim(lines[i + 1])):
            extra.append(lines[i].strip())
            i += 1
        text = content + (" " + " ".join(extra) if extra else "")
        # 子列表
        sub = ""
        if i < n:
            nm = re.match(r"^(\s*)([-*+]|\d+[.)])\s+", lines[i])
            if nm and len(nm.group(1).replace("\t", "    ")) > root_indent:
                sub, i = _parse_list(lines, i)
        parts.append(f"<li>{_inline(text)}{sub}</li>")
    return f"<{root_tag}>" + "".join(parts) + f"</{root_tag}>", i


def render_markdown(text):
    doc = _blocks(text.split("\n"), Doc())
    title = None
    for raw in text.split("\n"):
        m = re.match(r"^#\s+(.*?)\s*#*\s*$", raw.strip())
        if m:
            title = re.sub(r"<[^>]+>", "", m.group(1))
            break
    return title or "文档", "".join(doc.out), doc.toc


# ---------------------------------------------------------------- 页面模板

CSS = """
:root{--bg:#f7f5f0;--card:#fff;--ink:#2b2620;--muted:#7a7266;--accent:#b3541e;
--accent2:#1e6fb5;--ok:#2e7d32;--line:#e6e0d4;--code-bg:#26221c;--code-ink:#f0e9d8;
--side:#fbf9f4;--hover:#f0e7d6;--th:#f3eee2;--inline:#efe9d9;--warn:#fdf3e3;
--inline-fg:inherit;--shadow:rgba(60,45,25,.08)}
[data-theme=dark]{--bg:#282c34;--card:#21252b;--ink:#abb2bf;--muted:#8b93a3;
--accent:#d19a66;--accent2:#61afef;--ok:#98c379;--line:#3e4451;--code-bg:#1e2227;
--code-ink:#abb2bf;--side:#21252b;--hover:#2c313a;--th:#2c313a;--inline:#2c313a;
--warn:#2e2718;--inline-fg:#e5c07b;--shadow:rgba(0,0,0,.45)}
*{box-sizing:border-box}html{scroll-behavior:smooth}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.9 "Noto Sans SC","PingFang SC","Microsoft YaHei",sans-serif;transition:background .25s,color .25s}
.wrap{display:flex;max-width:1180px;margin:0 auto}
.toc{width:250px;flex-shrink:0;position:sticky;top:0;height:100vh;overflow:auto;padding:24px 14px;border-right:1px solid var(--line);background:var(--side)}
.toc h3{font-size:13px;color:var(--muted);margin:0 0 8px}
.toc a{display:block;font-size:13px;color:var(--ink);text-decoration:none;padding:4px 10px;border-radius:6px}
.toc a:hover{background:var(--hover)}.toc a.lv3{padding-left:24px;font-size:12.5px}
main{flex:1;min-width:0;max-width:860px;padding:28px 34px 80px}
.crumb{font-size:13.5px;color:var(--muted);margin-bottom:6px}.crumb a{color:var(--accent2)}
h1{font-size:27px;border-bottom:2px solid var(--accent);padding-bottom:8px}
h2{font-size:21px;border-bottom:1px solid var(--line);padding-bottom:6px;margin-top:34px}
h2,h3{color:var(--ink)}h3{font-size:18px}
article h2:first-of-type{margin-top:18px}
table{border-collapse:collapse;font-size:14px;margin:12px 0;display:block;overflow-x:auto}
th,td{border:1px solid var(--line);padding:7px 10px;text-align:left;vertical-align:top}
th{background:var(--th)}tr:nth-child(even) td{background:rgba(128,128,128,.06)}
code{background:var(--inline);color:var(--inline-fg);padding:1px 6px;border-radius:4px;font-size:13.5px;font-family:Consolas,monospace}
pre{background:var(--code-bg);color:var(--code-ink);padding:14px 16px;border-radius:8px;overflow-x:auto;font-size:13.5px;line-height:1.7;position:relative}
pre code{background:none;color:inherit;padding:0}
.copybtn{position:absolute;top:8px;right:8px;font-size:12px;border:1px solid #6b6252;background:rgba(255,255,255,.08);color:#f0e9d8;border-radius:6px;padding:2px 10px;cursor:pointer}
a{color:var(--accent2)}
blockquote{background:var(--warn);border-left:4px solid var(--accent);margin:12px 0;padding:8px 14px;border-radius:0 8px 8px 0}
blockquote p{margin:6px 0}
hr{border:none;border-top:1px solid var(--line);margin:24px 0}
img{max-width:100%}
details{border:1px solid var(--line);border-radius:8px;margin:8px 0;padding:8px 14px}
summary{cursor:pointer;font-weight:bold}
.topbar{display:flex;gap:10px;align-items:center;margin-bottom:10px}
.topbar .sp{flex:1}
.btn{border:1px solid var(--line);background:var(--card);color:var(--ink);border-radius:8px;padding:4px 14px;cursor:pointer;font-size:13.5px;text-decoration:none}
.btn:hover{border-color:var(--accent)}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(240px,1fr));gap:14px;margin:16px 0}
.acard{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:18px;box-shadow:0 2px 10px var(--shadow);text-decoration:none;color:var(--ink);display:block}
.acard:hover{border-color:var(--accent)}
.acard b{font-size:17px}.acard p{font-size:13.5px;color:var(--muted);margin:6px 0 0}
.frow{display:flex;gap:8px;align-items:baseline;padding:7px 10px;border-bottom:1px dashed var(--line);font-size:14.5px}
.frow a{text-decoration:none;color:var(--ink)}.frow a:hover{color:var(--accent)}
.frow .n{color:var(--muted);font-size:13px;white-space:nowrap}
.sib{margin-top:30px;border-top:1px solid var(--line);padding-top:12px;font-size:14px}
.sib a{margin-right:14px}
.meta{font-size:13px;color:var(--muted)}
@media(max-width:900px){.toc{display:none}main{padding:20px 16px 80px;max-width:none}}
"""

INIT_JS = """<script>(function(){var t=null;try{t=localStorage.getItem("mds-theme")}catch(e){}
if(!t&&matchMedia&&matchMedia("(prefers-color-scheme: dark)").matches)t="dark";
if(t)document.documentElement.setAttribute("data-theme",t);})();</script>"""

MAIN_JS = """
<script>
function toggleTheme(){var d=document.documentElement,r=d.getAttribute("data-theme")==="dark"?null:"dark";
if(r)d.setAttribute("data-theme",r);else d.removeAttribute("data-theme");
try{if(r)localStorage.setItem("mds-theme",r);else localStorage.removeItem("mds-theme")}catch(e){}}
document.querySelectorAll("pre").forEach(function(pre){var b=document.createElement("button");
b.className="copybtn";b.textContent="复制";b.onclick=function(){var c=pre.cloneNode(true);
var x=c.querySelector(".copybtn");if(x)x.remove();var t=c.innerText;
function ok(){b.textContent="已复制";setTimeout(function(){b.textContent="复制"},1200)}
if(navigator.clipboard&&navigator.clipboard.writeText)navigator.clipboard.writeText(t).then(ok,ok);
else{var ta=document.createElement("textarea");ta.value=t;document.body.appendChild(ta);
ta.select();try{document.execCommand("copy")}catch(e){}document.body.removeChild(ta);ok()}};
pre.appendChild(b);});
var q=document.getElementById("q");
if(q)q.addEventListener("input",function(){var v=q.value.toLowerCase();
document.querySelectorAll(".frow").forEach(function(r){
r.style.display=r.textContent.toLowerCase().indexOf(v)>=0?"":"none";});});
</script>
"""


def page(title, body, toc=(), crumb=""):
    items = "".join(f'<a class="lv{l}" href="#{a}">{html.escape(t)}</a>' for l, a, t in toc)
    return f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{html.escape(title)}</title><style>{CSS}</style>{INIT_JS}</head>
<body><div class="wrap"><nav class="toc"><h3>本页目录</h3>{items or '<p class="meta">（无小节）</p>'}
<h3 style="margin-top:18px">全站</h3><a href="/">首页</a><a href="/docs/">docs</a>
<a href="/.commit/">.commit 手记</a><a href="/.data-structures/">数据结构</a>
<a href="/.algorithms/">算法</a><a href="/junior-backend-guide.html">学习指南</a></nav>
<main><div class="topbar"><div class="crumb">{crumb}</div><div class="sp"></div>
<button class="btn" onclick="toggleTheme()">◐ 日夜</button></div>
<article>{body}</article></main></div>
{MAIN_JS}
</body></html>"""


def file_title(path):
    try:
        with open(path, encoding="utf-8") as f:
            for _ in range(30):
                line = f.readline()
                if not line:
                    break
                m = re.match(r"^#\s+(.*?)\s*#*\s*$", line.strip())
                if m:
                    return re.sub(r"<[^>]+>", "", m.group(1))[:60]
    except OSError:
        pass
    return os.path.basename(path)


# ---------------------------------------------------------------- HTTP 服务

TEXT_EXTS = {".zig", ".sh", ".zon", ".txt", ".json", ".yml", ".yaml", ".toml", ".c", ".h"}
LIB_SECTIONS = [
    ("docs", "docs/", "课程文档：从导学到 Raft、SQL、真网络（篇数现算）"),
    (".commit", ".commit/", "提交手记：每个 commit 的设计思考（篇数现算）"),
    (".data-structures", ".data-structures/", "数据结构手册：从跳表到 MVCC 事务（篇数现算）"),
    (".algorithms", ".algorithms/", "算法手册：从读写路径到 SQL 执行（篇数现算）"),
]


def lib_stats(root):
    out = []
    for name, rel, desc in LIB_SECTIONS:
        d = os.path.join(root, rel)
        try:
            files = [f for f in os.listdir(d) if f.endswith(".md")]
        except OSError:
            files = []
        out.append((name, rel, desc, len(files)))
    return out


class Handler(BaseHTTPRequestHandler):
    root = os.getcwd()
    server_version = "MDDocs/1.0"

    def log_message(self, *a):
        pass

    def _resolve(self, url_path):
        fs = urllib.parse.unquote(url_path)
        full = os.path.normpath(os.path.join(self.root, fs.lstrip("/")))
        if os.path.commonpath([self.root, full]) != self.root:
            return None
        return full

    def do_GET(self):
        u = urllib.parse.urlsplit(self.path)
        full = self._resolve(u.path)
        if full is None:
            return self._err(403, "拒绝访问：路径越界")
        query = urllib.parse.parse_qs(u.query)
        if os.path.isdir(full):
            if not u.path.endswith("/"):
                return self._redirect(u.path + "/")
            return self._directory(u.path, full)
        if not os.path.isfile(full):
            return self._err(404, "没有这个文件：" + html.escape(u.path))
        if full.endswith(".md") and "raw" not in query:
            return self._markdown(u.path, full)
        return self._static(full)

    # -- 页面 --
    def _send(self, body, ctype="text/html; charset=utf-8", code=200):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _err(self, code, msg):
        self._send(page(f"{code}", f"<h1>{code}</h1><p>{msg}</p>"
                        f'<p><a href="/">回首页</a></p>'), code=code)

    def _redirect(self, where):
        self.send_response(302)
        self.send_header("Location", where)
        self.end_headers()

    def _home(self):
        cards = "".join(
            f'<a class="acard" href="/{rel}"><b>{html.escape(name)}</b>'
            f"<p>{html.escape(desc)}</p><p class='meta'>{count} 篇 md</p></a>"
            for name, rel, desc, count in lib_stats(self.root))
        body = (f"<h1>furnacedb 学习文档站</h1>"
                f"<p>从跳表/红黑树到 SSTable，从 SQL 到 Raft：所有 <code>.md</code> 都已渲染为网页，直接点进去学。</p>"
                f'<div class="cards"><a class="acard" href="/junior-backend-guide.html">'
                f"<b>初级后端学习指南</b><p>7 阶段路线 + 自测 + 面试题，从这里出发</p></a>{cards}</div>"
                f"<h2>怎么用</h2><ul><li>左侧是四个文档库，点进去按篇目浏览</li>"
                f"<li>代码块右上角可复制；右上角 ◐ 切日夜模式（Atom One Dark 暗夜）</li>"
                f"<li>目录页顶部有搜索框，可按标题过滤</li>"
                f"<li>任何 <code>.md</code> 加 <code>?raw=1</code> 看原文；<code>.zig</code> 直接看源码</li></ul>")
        self._send(page("furnacedb 学习文档站", body, crumb="首页"))

    def _directory(self, url_path, full):
        if url_path == "/":
            return self._home()
        try:
            entries = sorted(os.listdir(full))
        except OSError:
            return self._err(404, "目录不可读")
        dirs = [e for e in entries if os.path.isdir(os.path.join(full, e)) and not e.startswith((".git", ".zig-cache", "zig-out"))]
        mds = [e for e in entries if e.endswith(".md")]
        others = [e for e in entries if e not in dirs and e not in mds and not e.startswith(".")]
        rel = url_path.strip("/")
        crumb = f'<a href="/">首页</a> / {html.escape(rel)}'
        rows = "".join(
            f'<div class="frow"><span class="n">目录</span><a href="{url_path}{urllib.parse.quote(e)}/">{html.escape(e)}/</a></div>'
            for e in dirs)
        for e in mds:
            t = file_title(os.path.join(full, e))
            rows += (f'<div class="frow"><span class="n">文档</span>'
                     f'<a href="{url_path}{urllib.parse.quote(e)}">{html.escape(t)}</a>'
                     f'<span class="meta">{html.escape(e)}</span></div>')
        for e in others:
            rows += (f'<div class="frow"><span class="n">文件</span>'
                     f'<a href="{url_path}{urllib.parse.quote(e)}">{html.escape(e)}</a></div>')
        body = (f"<h1>{html.escape(rel or '首页')}</h1>"
                f'<p><input id="q" placeholder="过滤本页：输入标题关键字…" '
                f'style="width:100%;padding:8px 12px;border:1px solid var(--line);border-radius:8px;background:var(--card);color:var(--ink)">'
                f"</p>" + (rows or "<p>空目录</p>"))
        self._send(page(rel, body, crumb=crumb))

    def _markdown(self, url_path, full):
        try:
            with open(full, encoding="utf-8") as f:
                text = f.read()
        except OSError:
            return self._err(404, "文件不可读")
        title, body, toc = render_markdown(text)
        parent = os.path.dirname(url_path.rstrip("/"))
        base = os.path.basename(url_path)
        rel = url_path.strip("/")
        parts = [p for p in rel.split("/") if p]
        crumb = '<a href="/">首页</a> / ' + " / ".join(
            f'<a href="/{"/".join(parts[:k + 1])}{"/" if k < len(parts) - 1 else ""}">{html.escape(p)}</a>'
            for k, p in enumerate(parts))
        # 同目录兄弟文档
        try:
            sibs = sorted(e for e in os.listdir(os.path.dirname(full)) if e.endswith(".md"))
        except OSError:
            sibs = []
        sib = "".join(
            f'<a href="{parent + "/" if parent != "/" else "/"}{urllib.parse.quote(e)}">'
            f"{'▶ ' if e == base else ''}{html.escape(e)}</a>" for e in sibs)
        body += (f'<div class="sib"><b>同目录继续学：</b><br>{sib}<br><br>'
                 f'<a href="{html.escape(url_path)}?raw=1">看 Markdown 原文</a></div>')
        self._send(page(title, body, toc, crumb))

    def _static(self, full):
        ext = os.path.splitext(full)[1].lower()
        if ext in TEXT_EXTS:
            ctype = "text/plain; charset=utf-8"
        else:
            ctype, _ = mimetypes.guess_type(full)
            ctype = ctype or "application/octet-stream"
            if ctype.startswith("text/"):
                ctype += "; charset=utf-8"
        try:
            with open(full, "rb") as f:
                data = f.read()
        except OSError:
            return self._err(404, "文件不可读")
        if len(data) > 20 * 1024 * 1024:
            return self._err(413, "文件太大（>20MB），不在线展示")
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main():
    ap = argparse.ArgumentParser(description="furnacedb 学习文档服务器")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--dir", default=".")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--open", action="store_true", help="启动后自动打开浏览器")
    args = ap.parse_args()
    Handler.root = os.path.realpath(args.dir)
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    url = f"http://{args.host}:{args.port}/"
    print(f"文档站已启动：{url}  （Ctrl-C 停止）")
    if args.open:
        import webbrowser
        webbrowser.open(url)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n已停止")


if __name__ == "__main__":
    main()
