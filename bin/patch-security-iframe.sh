#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# patch-security-iframe.sh
#
# Airflow 3.x bug workarounds for FAB Security pages under subpath:
#
#   1. .startsWith("/auth/")  →  .includes("/auth/")
#      Fixes: iframe pathname check fails with subpath (e.g. /LIFT/auth/...)
#
#   2. Replace iframe rendering with direct navigation (window.location.href)
#      Fixes: iframe causes React removeChild DOM errors
#
# Files are patched in-place (no rename) to avoid breaking dynamic imports.
# ---------------------------------------------------------------------------
set -euo pipefail

UI_DIST="${AIRFLOW_UI_DIST:-/home/airflow/.local/lib/python3.12/site-packages/airflow/ui/dist}"
ASSETS="$UI_DIST/assets"

if [ ! -d "$ASSETS" ]; then
    echo "[patch-security-iframe] UI dist dir not found — skipping."
    exit 0
fi

PATCHED=0
for js in "$ASSETS"/index-*.js; do
    [ -f "$js" ] || continue
    BASENAME=$(basename "$js")
    CHANGED=0

    # Fix subpath pathname check
    if grep -q '.startsWith("/auth/")' "$js"; then
        sed -i 's|\.startsWith("/auth/")|.includes("/auth/")|g' "$js"
        echo "[patch] $BASENAME: startsWith → includes"
        CHANGED=1
    fi

    # Replace iframe with direct page navigation to avoid React DOM errors.
    # Matches the iframe JSX and replaces with window.location.href redirect.
    if grep -q 'id:"security-iframe"' "$js"; then
        sed -i 's|N\.jsx(oo,{flexGrow:1,m:-3,children:N\.jsx("iframe",{id:"security-iframe",onLoad:f,sandbox:R2s,src:a\.href,style:{height:"100%",width:"100%"},title:a\.text})})|(window.location.href=a.href,null)|g' "$js"
        # Also handle already partially patched variants (no onLoad, no sandbox)
        sed -i 's|N\.jsx(oo,{flexGrow:1,m:-3,children:N\.jsx("iframe",{id:"security-iframe",src:a\.href,style:{height:"100%",width:"100%"},title:a\.text})})|(window.location.href=a.href,null)|g' "$js"
        echo "[patch] $BASENAME: iframe → direct navigation"
        CHANGED=1
    fi

    [ "$CHANGED" -eq 1 ] && PATCHED=1 || echo "[patch] $BASENAME — already patched"
done

[ "$PATCHED" -eq 0 ] && echo "[patch-security-iframe] Nothing to patch."
exit 0
