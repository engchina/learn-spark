"""Markdown 原稿と実機の図版を組み合わせて B5 判の PDF を作る。"""
import html
import os
import re
from pathlib import Path
from urllib.parse import urljoin

import markdown
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
BOOK = ROOT / "book"
LEVELS = ["初級編", "中級編", "上級編", "宣言型パイプライン編", "宣言型パイプライン実践編", "履歴・復旧・配信編"]


def render(text, source):
    body = markdown.markdown(text, extensions=["fenced_code", "tables"])
    base = "https://github.com/engchina/learn-spark/blob/main/" + source.relative_to(ROOT).as_posix()
    return re.sub(r'<a href="([^"#][^"]*)"', lambda m: '<a href="' + urljoin(base, m[1]) + '"', body)


def sheet(body, header, chapter="", style="", anchor=""):
    return (f'<section class="sheet {style}" data-chapter="{chapter}" id="{anchor}">'
            f'<div class="running">{header}</div><main>{body}</main>'
            '<footer><span>手を動かして学ぶ Apache Spark 4.3.0</span><b></b></footer></section>')


def manuscript():
    sheets = ['<section class="sheet cover"><span>WSL 2　／　Ubuntu 24.04</span>'
              '<div class="rule"></div><h1>手を動かして学ぶ<br>Apache Spark</h1>'
              '<p>4.3.0 対応　日本語ハンズオン</p>'
              '<div class="imprint">対話シェルから宣言型パイプラインまで<br>書店の伝票で学ぶ　全 60 章</div></section>']
    intro = (ROOT / "README.md").read_text().split("### 本書の使い方")[1].split("### 第1部")[0]
    sheets.append(sheet("<h1>本書の使い方</h1>" + render(intro, ROOT / "README.md"), "はじめに"))
    chapters = sorted((ROOT / "course").glob("0*/ch*.md"))
    if [p.stem for p in chapters] != [f"ch{i:02}" for i in range(1, 61)]:
        raise ValueError("本文の章番号は 01 から 60 まで連続している必要があります。")
    titles = [p.read_text().splitlines()[0].split("　", 1)[1] for p in chapters]
    for part, level in enumerate(LEVELS):
        toc = f'<div class="eyebrow">目次　／　第 {part + 1} 部</div><h1>{level}</h1>'
        for i in range(part * 10, part * 10 + 10):
            toc += (f'<a href="#ch{i+1}"><b>{i+1:02}</b><span>{html.escape(titles[i])}</span>'
                    '<small></small></a>')
        sheets.append(sheet(toc, "目次", style="toc"))
    for n, path in enumerate(chapters, 1):
        text = re.split(r"^> .*?\n\n", path.read_text(), maxsplit=1, flags=re.M)[1].rsplit("\n\n", 1)[0]
        text = text.replace("../images/", (ROOT / "course/images").as_uri() + "/")
        sections = re.split(r"\n(?=## )", text.strip())
        header = f"第 {n} 章　{titles[n-1]}"
        first = f'<div class="eyebrow">{LEVELS[(n-1)//10]}　／　第 {n} 章</div><h1>{titles[n-1]}</h1>'
        for j, section in enumerate(sections):
            body = (first if j == 0 else "") + render(section, path)
            sheets.append(sheet(body, header, str(n), anchor=f"ch{n}" if j == 0 else ""))
    guide = (BOOK / "guide.md").read_text()
    for section in re.split(r"^## ", guide, flags=re.M)[1:]:
        title, content = section.split("\n", 1)
        sheets.append(sheet(f'<div class="eyebrow">巻末ガイド</div><h1>{title}</h1>' + render(content, BOOK / "guide.md"), "巻末ガイド"))
    return "".join(sheets)


def main():
    proof = ROOT / ".lab/proof.html"
    proof.parent.mkdir(exist_ok=True)
    proof.write_text('<!doctype html><html lang="ja"><meta charset="utf-8"><title>手を動かして学ぶ Apache Spark 4.3.0</title>'
                     + '<style>' + (BOOK / "print.css").read_text() + '</style>' + manuscript())
    with sync_playwright() as api:
        browser = api.chromium.launch(executable_path=os.environ.get("BOOK_CHROMIUM"))
        page = browser.new_page()
        page.goto(proof.as_uri())
        page.evaluate("document.fonts.ready")
        page.evaluate("""async () => {
          function fits(p) {
            return p.querySelector('main').getBoundingClientRect().bottom + 10 <
                   p.querySelector('footer').getBoundingClientRect().top;
          }
          for (const p of document.querySelectorAll('.sheet[data-chapter]')) {
            if (fits(p)) continue;
            const blocks = [...p.querySelector('main').children];
            const insertBefore = p.nextSibling;
            p.querySelector('main').replaceChildren();
            let current = p;
            for (let i = 0; i < blocks.length; i++) {
              const group = document.createElement('div');
              group.append(blocks[i]);
              if (group.querySelector('img') && blocks[i+1]?.querySelector('em')) group.append(blocks[++i]);
              current.querySelector('main').append(group);
              if (!fits(current)) {
                group.remove();
                const extra = p.cloneNode(true);
                extra.removeAttribute('id');
                extra.querySelector('main').replaceChildren(group);
                p.parentNode.insertBefore(extra, insertBefore);
                current = extra;
              }
            }
          }
          for (const p of document.querySelectorAll('.sheet[data-chapter]')) {
            if (!p.isConnected || !p.dataset.chapter) continue;
            let next = p.nextElementSibling;
            while (next && next.dataset.chapter === p.dataset.chapter) {
              const content = next.querySelector('main');
              const group = document.createElement('div');
              group.append(...content.children);
              p.querySelector('main').append(group);
              if (!fits(p)) { content.append(...group.children); group.remove(); break; }
              next.remove();
              next = p.nextElementSibling;
            }
          }
          await Promise.all([...document.images].map(im => im.decode()));
          const pages = [...document.querySelectorAll('.sheet')];
          for (const [i, p] of pages.entries()) {
            if (!p.querySelector('footer')) continue;
            if (!fits(p)) throw Error('ページの高さを超えています: ' + (i+1) + ' ' + p.innerText.slice(0,65));
            if ([...p.querySelectorAll('img')].some(im => !im.naturalWidth)) throw Error('図版がありません');
            p.querySelector('footer b').textContent = i+1;
          }
          for (const link of document.querySelectorAll('.toc a')) {
            link.querySelector('small').textContent = pages.indexOf(document.querySelector(link.hash))+1;
          }
        }""")
        page.pdf(path=BOOK / "learn-spark-ja.pdf", print_background=True,
                 prefer_css_page_size=True, outline=True, tagged=True)
        browser.close()


if __name__ == "__main__":
    main()
