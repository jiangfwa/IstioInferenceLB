#!/usr/bin/env bash
# 从 archify 交付的 HTML 里抽出内联 SVG + 主题样式，用 Chrome headless 截成 2x PNG。
# usage: ./docs/scripts/svg2png.sh docs/diagrams/01-principle.html 1180 700 docs/images/01-principle.png
set -euo pipefail

html="$1"; w="${2:-1180}"; h="${3:-700}"; out="${4:?output png required}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

python3 - "$html" "$tmp/wrap.html" "$w" "$h" <<'PY'
import re, sys
html = open(sys.argv[1], encoding='utf-8').read()
styles = re.findall(r'<style[^>]*>([\s\S]*?)</style>', html)
svgs = re.findall(r'<svg[\s\S]*?</svg>', html)
if not svgs:
    raise SystemExit('no inline svg found')
svg = max(svgs, key=len)
theme = 'dark'
m = re.search(r'<html[^>]*data-theme="(dark|light)"', html)
if m:
    theme = m.group(1)
css = '\n'.join(styles)
doc = f'''<!doctype html><html data-theme="{theme}" data-preset="classic"><meta charset="utf-8">
<style>{css}</style>
<style>
html,body{{margin:0;padding:0;background:#020617;overflow:hidden}}
body>svg{{display:block;width:{sys.argv[3]}px;height:{sys.argv[4]}px}}
</style>
{svg}
'''
open(sys.argv[2], 'w', encoding='utf-8').write(doc)
PY

"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \
  --headless=new --disable-gpu --hide-scrollbars --no-sandbox \
  --user-data-dir="$tmp/chrome" --crash-dumps-dir="$tmp/crash" \
  --force-device-scale-factor=2 --window-size="${w},${h}" \
  --screenshot="$out" "file://$tmp/wrap.html" >/dev/null 2>&1 || true

[ -s "$out" ] && echo "wrote $out ($(du -h "$out" | cut -f1))" || { echo "screenshot failed"; exit 1; }
