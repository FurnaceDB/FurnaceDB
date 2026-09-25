#!/usr/bin/env python3
"""用 md 串联清单重新生成 junior-backend-guide.html 里由 md 派生的部分.

设计目标:调整 md(增删/改名/调序)后跑一次本脚本,html 自动对应上,
而不是靠人肉逐处改数字和表格.

事实来源(单向,html 里的派生区每次全量重写):
  附录 A 编年史:顺序 = `git log --reverse`(时间从旧到新);
    链接有无 = `.commit/<hash>-*.md` 是否存在;
    一句话/阶段 = 沿用 html 旧行的手写值,新提交用 git subject + `待归类`.
  附录 B 数据结构:串联顺序 = `.data-structures/README.md` 地图总表出现顺序,
    不在表里的 md 按文件名追加;`解决什么/复杂度` 跟 README 表走,
    结构名/阶段沿用 html 旧值(新文件用标题 + `待归类`).
  附录 C 算法:同 B,顺序跟 `.algorithms/README.md` 地图总表.
  计数(提交数/结构数/算法数/docs 篇数) = 现场数出来,同步 hero/导航/标题.

用法:
    python3 scripts/build-guide.py [--check] [--root .]
    --check 只校验 html 是否新鲜,不写文件(CI 用,过期 exit 1).
"""

import argparse
import html as _html
import os
import re
import subprocess
import sys

GUIDE = "junior-backend-guide.html"
DS_DIR = ".data-structures"
AL_DIR = ".algorithms"
COMMIT_DIR = ".commit"
DOCS_DIR = "docs"

STAGE_TODO = "待归类"


def _esc(s):
    return _html.escape(s, quote=False)


def _md_inline_to_html(s):
    """README 表格 cell(行内 md 子集)转 html: `code` + [x](y) 取文字."""
    s = re.sub(r"`([^`]+)`", lambda m: "<code>%s</code>" % _esc(m.group(1)), s)
    s = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1", s)
    return s


def git_commits(root):
    out = subprocess.check_output(
        ["git", "log", "--reverse", "--pretty=format:%h%x00%s"],
        cwd=root, text=True,
    )
    commits = []
    for line in out.split("\n"):
        if not line.strip():
            continue
        h, _, s = line.partition("\x00")
        commits.append((h.strip(), s.strip()))
    return commits


def commit_note_map(root):
    d = os.path.join(root, COMMIT_DIR)
    m = {}
    for f in sorted(os.listdir(d)):
        if f.endswith(".md") and f != "README.md":
            m[f.split("-")[0]] = f
    return m


def md_files(root, rel):
    d = os.path.join(root, rel)
    return sorted(f for f in os.listdir(d) if f.endswith(".md") and f != "README.md")


def file_title(root, rel, fname):
    p = os.path.join(root, rel, fname)
    try:
        with open(p, encoding="utf-8") as f:
            for _ in range(30):
                line = f.readline()
                if not line:
                    break
                m = re.match(r"^#\s+(.*?)\s*#*\s*$", line.strip())
                if m:
                    return re.sub(r"<[^>]+>", "", m.group(1))[:40]
    except OSError:
        pass
    return fname


def parse_readme_map(root, rel):
    """解析 README 地图总表,返回 (order, info). info[fname]={label,solve,comp}."""
    p = os.path.join(root, rel, "README.md")
    order, info = [], {}
    try:
        lines = open(p, encoding="utf-8").read().splitlines()
    except OSError:
        return order, info
    for line in lines:
        line = line.strip()
        if not line.startswith("|"):
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) < 3 or cells[0] == "#" or re.fullmatch(r":?-+:?", cells[0]):
            continue
        m = re.search(r"\[([^\]]+)\]\(([^)]+)\)", cells[1])
        if m:
            label, target = m.group(1).strip(), m.group(2).strip()
            fname = os.path.basename(target.split("#")[0])
        else:
            # .algorithms/README 风格: ★ `lsm-path.md` 城市大脑(无 md 链接)
            b = re.search(r"`([A-Za-z0-9_.\-]+\.md)`\s*(.*)", cells[1])
            if not b:
                continue
            fname = os.path.basename(b.group(1).strip())
            label = b.group(2).strip() or fname[:-3]
        if not fname.endswith(".md"):
            continue
        solve = cells[2] if len(cells) > 2 else ""
        comp = cells[3] if len(cells) > 3 else ""
        if fname not in info:
            order.append(fname)
        info[fname] = {"label": label, "solve": solve, "comp": comp}
    return order, info


def _section_table_span(s, sec_id):
    sec = re.search(
        r'<section[^>]*\bid="%s"[^>]*>(.*?)</section>' % re.escape(sec_id),
        s, re.S,
    )
    if not sec:
        return None, None, None
    body = sec.group(1)
    t = re.search(r"<table>.*?</table>", body, re.S)
    if not t:
        return sec, None, None
    start = sec.start(1) + t.start()
    end = sec.start(1) + t.end()
    return sec, (start, end), t.group(0)


def _cells_of_row(tr):
    return re.findall(r"<td>(.*?)</td>", tr, re.S)


def parse_old_chron(table_html):
    """hash -> (oneliner_html, stage_html). 表头行(含 <th>)跳过."""
    old = {}
    for tr in re.findall(r"<tr>.*?</tr>", table_html, re.S):
        if "<th" in tr:
            continue
        cells = _cells_of_row(tr)
        if len(cells) != 4:
            continue
        m = re.search(r">([0-9a-f]{5,40})<", cells[1])
        h = m.group(1) if m else re.sub(r"<[^>]+>", "", cells[1]).strip()
        if h:
            old[h] = (cells[2], cells[3])
    return old


def parse_old_index(table_html, ncols, dir_prefix):
    """fname -> tuple(cells). 用于附录 B/C 的旧值沿用."""
    old = {}
    for tr in re.findall(r"<tr>.*?</tr>", table_html, re.S):
        if "<th" in tr:
            continue
        cells = _cells_of_row(tr)
        if len(cells) != ncols:
            continue
        m = re.search(r'href="%s([^"]+)"' % re.escape(dir_prefix), cells[1])
        if m:
            old[m.group(1)] = tuple(cells)
    return old


def build_chron_table(commits, note_map, old):
    rows = []
    for i, (h, subject) in enumerate(commits, 1):
        if h in old:
            oneliner, stage = old[h]
        else:
            oneliner, stage = _esc(subject), STAGE_TODO
        cell = '<a href="%s/%s">%s</a>' % (COMMIT_DIR, note_map[h], h) if h in note_map else h
        rows.append("<tr><td>%d</td><td>%s</td><td>%s</td><td>%s</td></tr>"
                    % (i, cell, oneliner, stage))
    return ("<table>\n    <tr><th>#</th><th>提交</th><th>一句话学什么</th><th>所属阶段</th></tr>\n"
            + "\n".join("    " + r for r in rows) + "\n  </table>")


def build_ds_table(order, info, old, root):
    rows = []
    for i, f in enumerate(order, 1):
        o = old.get(f)
        r = info.get(f, {})
        if o:
            structcell, stage = o[1], o[4]
        else:
            label = r.get("label") or file_title(root, DS_DIR, f)
            structcell = '<a href="%s/%s">%s</a>' % (DS_DIR, f, _esc(label))
            stage = STAGE_TODO
        if r.get("solve"):
            solve = _md_inline_to_html(r["solve"])
        elif o:
            solve = o[2]
        else:
            solve = "（见正文）"
        if r.get("comp"):
            comp = _md_inline_to_html(r["comp"])
        elif o:
            comp = o[3]
        else:
            comp = "—"
        rows.append("<tr><td>%d</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>"
                    % (i, structcell, solve, comp, stage))
    return ("<table>\n    <tr><th>#</th><th>结构</th><th>解决什么</th><th>复杂度</th><th>阶段</th></tr>\n"
            + "\n".join("    " + r for r in rows) + "\n  </table>")


def build_al_table(order, info, old, root):
    rows = []
    for i, f in enumerate(order, 1):
        o = old.get(f)
        r = info.get(f, {})
        if o:
            algcell, stage = o[1], o[3]
        else:
            label = r.get("label") or file_title(root, AL_DIR, f)
            algcell = '<a href="%s/%s">%s</a>' % (AL_DIR, f, _esc(label))
            stage = STAGE_TODO
        if r.get("solve"):
            inout = _md_inline_to_html(r["solve"])
        elif o:
            inout = o[2]
        else:
            inout = "（见正文）"
        rows.append("<tr><td>%d</td><td>%s</td><td>%s</td><td>%s</td></tr>"
                    % (i, algcell, inout, stage))
    return ("<table>\n    <tr><th>#</th><th>算法</th><th>输入→输出</th><th>阶段</th></tr>\n"
            + "\n".join("    " + r for r in rows) + "\n  </table>")


def build(root):
    commits = git_commits(root)
    note_map = commit_note_map(root)
    ds_order, ds_info = parse_readme_map(root, DS_DIR)
    al_order, al_info = parse_readme_map(root, AL_DIR)
    for f in md_files(root, DS_DIR):
        if f not in ds_info:
            ds_order.append(f)
    for f in md_files(root, AL_DIR):
        if f not in al_info:
            al_order.append(f)

    n_c, n_d, n_a = len(commits), len(md_files(root, DS_DIR)), len(md_files(root, AL_DIR))
    n_docs = len(md_files(root, DOCS_DIR))

    gp = os.path.join(root, GUIDE)
    s = open(gp, encoding="utf-8").read()

    _, _, chron_tab = _section_table_span(s, "chron")
    _, _, ds_tab = _section_table_span(s, "idx-ds")
    _, _, al_tab = _section_table_span(s, "idx-al")
    if not (chron_tab and ds_tab and al_tab):
        raise SystemExit("html 里找不到 chron/idx-ds/idx-al 三张表,先检查 section id")

    old_chron = parse_old_chron(chron_tab)
    old_ds = parse_old_index(ds_tab, 5, DS_DIR + "/")
    old_al = parse_old_index(al_tab, 4, AL_DIR + "/")

    new_chron = build_chron_table(commits, note_map, old_chron)
    new_ds = build_ds_table(ds_order, ds_info, old_ds, root)
    new_al = build_al_table(al_order, al_info, old_al, root)

    # 派生表全量替换(表外手写内容不动;表内手写沿用逻辑见上)
    for sec_id, new_tab in (("chron", new_chron), ("idx-ds", new_ds), ("idx-al", new_al)):
        _, span, _ = _section_table_span(s, sec_id)
        s = s[:span[0]] + new_tab + s[span[1]:]

    # 计数同步:hero/导航/标题(只碰数字,不碰结构)
    s = re.sub(r"附录 A\. Commit 编年史（\d+ 个）", "附录 A. Commit 编年史（%d 个）" % n_c, s)
    s = re.sub(r"附录 A\. Commit 编年史：\d+ 个提交一句话",
               "附录 A. Commit 编年史：%d 个提交一句话" % n_c, s)
    s = re.sub(r"附录 B\. 数据结构索引（\d+）", "附录 B. 数据结构索引（%d）" % n_d, s)
    s = re.sub(r"附录 B\. 数据结构索引（\d+ 种）", "附录 B. 数据结构索引（%d 种）" % n_d, s)
    s = re.sub(r"附录 C\. 算法索引（\d+）", "附录 C. 算法索引（%d）" % n_a, s)
    s = re.sub(r"附录 C\. 算法索引（\d+ 种）", "附录 C. 算法索引（%d 种）" % n_a, s)
    s = re.sub(r"综合仓库全部 \d+ 个提交、\d+ 种数据结构、\d+ 种算法、\d+ 篇 docs",
               "综合仓库全部 %d 个提交、%d 种数据结构、%d 种算法、%d 篇 docs"
               % (n_c, n_d, n_a, n_docs), s)
    return s, {"commits": n_c, "ds": n_d, "al": n_a, "docs": n_docs}


def check_html(s, root):
    """链接 0 缺失、锚点 0 缺失、标签配平. 返回错误列表."""
    errs = []
    hrefs = sorted(set(re.findall(r'href="([^"]+)"', s)))
    missing = [h for h in hrefs
               if not h.startswith("#") and not os.path.exists(os.path.normpath(os.path.join(root, h)))]
    if missing:
        errs.append("缺失链接 %d: %s" % (len(missing), missing[:10]))
    ids = set(re.findall(r'id="([^"]+)"', s))
    missing_a = sorted({a[1:] for a in hrefs if a.startswith("#")} - ids)
    if missing_a:
        errs.append("缺失锚点: %s" % missing_a)
    from html.parser import HTMLParser

    class P(HTMLParser):
        def __init__(self):
            super().__init__(convert_charrefs=True)
            self.stack = []
            self.errs = []
            self.void = {"meta", "br", "input", "link", "img", "hr"}

        def handle_starttag(self, t, a):
            if t not in self.void:
                self.stack.append(t)

        def handle_endtag(self, t):
            if t in self.void:
                return
            if self.stack and self.stack[-1] == t:
                self.stack.pop()
            else:
                self.errs.append(t)

    p = P()
    p.feed(s)
    if p.stack or p.errs:
        errs.append("标签未配平: 未闭合=%s 错位=%s" % (p.stack[:5], p.errs[:5]))
    return errs


def main():
    ap = argparse.ArgumentParser(description="用 md 串联清单重建指南 html 派生区")
    ap.add_argument("--check", action="store_true", help="只校验新鲜度,不写文件")
    ap.add_argument("--root", default=".")
    args = ap.parse_args()
    root = os.path.realpath(args.root)
    new, stats = build(root)
    errs = check_html(new, root)
    gp = os.path.join(root, GUIDE)
    if args.check:
        cur = open(gp, encoding="utf-8").read()
        if cur != new:
            print("指南 html 已过期:md 串联变了但 html 没重建,请跑 python3 scripts/build-guide.py")
            print("现场计数:", stats)
            return 1
        if errs:
            print("校验失败:", "; ".join(errs))
            return 1
        print("新鲜:html 与 md 串联对应", stats)
        return 0
    if errs:
        print("警告:", "; ".join(errs), file=sys.stderr)
    open(gp, "w", encoding="utf-8").write(new)
    print("已重建 %s: %d 提交/%d 结构/%d 算法/%d docs" % (
        GUIDE, stats["commits"], stats["ds"], stats["al"], stats["docs"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
