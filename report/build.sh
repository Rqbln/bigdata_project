#!/usr/bin/env bash
# Génère report/rapport.pdf (A4, 4 pages maximum) à partir de report/rapport.html avec Chrome sans interface.
set -euo pipefail
cd "$(dirname "$0")"
CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
"$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --print-to-pdf=rapport.pdf "file://$PWD/rapport.html" 2>/dev/null
python3 -c "import re; n=max(map(int, re.findall(rb'/Count (\d+)', open('rapport.pdf','rb').read()))); print(f'rapport.pdf : {n} page(s)'); assert n <= 4, 'plus de 4 pages'"
