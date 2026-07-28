#!/bin/bash
# 已合并至 migrate.sh，此脚本保留为兼容入口
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$SCRIPT_DIR/migrate.sh" "$@"
