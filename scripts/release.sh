#!/usr/bin/env bash
# a7gent 发布打包脚本（M15' D4）
#
# 用法: ./scripts/release.sh
#
# 流程:
#   1. 校验工作区干净（git status --porcelain 为空）
#   2. cargo build --release
#   3. 组装 dist/a7gent-<version>-x86_64-unknown-linux-gnu/
#      （二进制 + README.md + LICENSE + CHANGELOG.md + examples/，目录缺失时跳过并标注）
#   4. tar.gz + SHA256SUMS（附构建机 ldd --version 与产物依赖清单）
#   5. 干净空目录解包自测三步：--version / demo run / serve /health
#
# glibc 兼容决策树（复审 P8）:
#   产物依赖构建机的 glibc。同机干净目录测不出 glibc 不兼容，真实检验在目标机器
#   （M15' 切片 7 用户本地机）。
#   - 目标机器 glibc >= 构建机: 直接用 x86_64-unknown-linux-gnu 产物。
#   - 目标机器 glibc 更旧: 切换 musl 静态目标重出——
#       rustup target add x86_64-unknown-linux-musl
#       cargo build --release --target x86_64-unknown-linux-musl
#     并把下面的 TARGET 改为 x86_64-unknown-linux-musl、BIN_DIR 改为
#     target/x86_64-unknown-linux-musl/release；musl 产物不依赖 glibc。
#
# 不做: 安装器、自更新、CI、代码签名、多平台矩阵（v0.6+）。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

fail() { echo "release.sh: $*" >&2; exit 1; }

command -v cargo >/dev/null || fail "未找到 cargo，请先安装 Rust 工具链"
command -v curl >/dev/null || fail "未找到 curl（自测 /health 需要）"

if [ -n "$(git status --porcelain)" ]; then
    git status --short >&2
    fail "工作区不干净，先提交或清理再打包"
fi

VERSION="$(grep -m1 '^version' Cargo.toml | cut -d'"' -f2)"
[ -n "$VERSION" ] || fail "无法从 Cargo.toml 读取 version"

TARGET="x86_64-unknown-linux-gnu"
BIN_DIR="target/release"
NAME="a7gent-${VERSION}-${TARGET}"
DIST="$ROOT/dist"
PKG="$DIST/$NAME"

echo "==> 构建 a7gent $VERSION（release）"
cargo build --release

echo "==> 组装 $PKG"
rm -rf "$PKG" "$DIST/$NAME.tar.gz"
mkdir -p "$PKG"
cp "$BIN_DIR/a7gent" "$PKG/"
cp README.md LICENSE CHANGELOG.md "$PKG/"
if [ -d examples ]; then
    cp -R examples "$PKG/examples"
else
    echo "    注: examples/ 不存在，已跳过（M15' 切片 5 前允许缺失）"
fi

echo "==> 记录构建机与产物依赖"
BUILD_LIBC="$(ldd --version 2>/dev/null | head -n 1 || echo "未知")"
BUILD_KERNEL="$(uname -srm)"
BUILD_TOOLCHAIN="$(rustc --version 2>/dev/null || echo "未知")"
if ARTIFACT_LDD="$(ldd "$PKG/a7gent" 2>&1)"; then
    : # 动态链接产物，保留 ldd 输出
else
    ARTIFACT_LDD="（ldd 不可用或静态链接）: $ARTIFACT_LDD"
fi

echo "==> 打包 tar.gz + SHA256SUMS"
tar -C "$DIST" -czf "$DIST/$NAME.tar.gz" "$NAME"
SUM="$(sha256sum "$DIST/$NAME.tar.gz" | cut -d' ' -f1)"
{
    echo "# a7gent $VERSION 发布产物"
    echo "# 构建时间: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    echo "# 构建机 libc: $BUILD_LIBC"
    echo "# 构建机内核: $BUILD_KERNEL"
    echo "# 构建工具链: $BUILD_TOOLCHAIN"
    echo "# 产物 ldd 依赖:"
    while IFS= read -r line; do
        echo "#   $line"
    done <<<"$ARTIFACT_LDD"
    echo "$SUM  $NAME.tar.gz"
} >"$DIST/SHA256SUMS"
echo "    $DIST/$NAME.tar.gz"
echo "    $DIST/SHA256SUMS"

echo "==> 干净目录解包自测"
TEST_DIR="$(mktemp -d)"
SERVE_PID=""
cleanup() {
    if [ -n "$SERVE_PID" ]; then
        kill "$SERVE_PID" 2>/dev/null || true
        wait "$SERVE_PID" 2>/dev/null || true
    fi
    # 自测全部通过才删目录；失败时保留 run.log / serve.log 供排查。
    if [ -f "$TEST_DIR/.selftest-ok" ]; then
        rm -rf "$TEST_DIR"
    elif [ -d "$TEST_DIR" ]; then
        echo "自测未完成，保留诊断目录: $TEST_DIR" >&2
    fi
}
trap cleanup EXIT
tar -C "$TEST_DIR" -xzf "$DIST/$NAME.tar.gz"
BIN="$TEST_DIR/$NAME/a7gent"

got="$("$BIN" --version)"
[ "$got" = "a7gent $VERSION" ] || fail "--version 输出不符: $got"
echo "    --version: $got"

# demo run 在解包目录内执行，确保测的是干净目录而不是仓库根。
(
    cd "$TEST_DIR"
    "$BIN" run investigation "打包自测" --db ./selftest.db \
        --yes --approve --accept > run.log 2>&1
) || fail "demo run 失败，见 $TEST_DIR/run.log"
grep -q "已验收" "$TEST_DIR/run.log" || fail "demo run 未到达「已验收」"
echo "    demo run: 已验收"

PORT=""
for p in $(seq 17878 17900); do
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
        PORT="$p"
        break
    fi
done
[ -n "$PORT" ] || fail "17878-17900 没有空闲端口"
(
    cd "$TEST_DIR"
    exec "$BIN" serve --bind "127.0.0.1:$PORT" --db ./selftest.db
) >"$TEST_DIR/serve.log" 2>&1 &
SERVE_PID=$!
health=""
for _ in $(seq 1 100); do
    if health="$(curl -fsS "http://127.0.0.1:$PORT/health" 2>/dev/null)"; then
        break
    fi
    health=""
    sleep 0.1
done
[ -n "$health" ] || fail "serve 10 秒内未就绪，见 $TEST_DIR/serve.log"
echo "$health" | grep -q "\"version\":\"$VERSION\"" \
    || fail "/health 的 version 与 $VERSION 不符: $health"
echo "    serve /health: $health"
kill "$SERVE_PID" 2>/dev/null || true
wait "$SERVE_PID" 2>/dev/null || true
SERVE_PID=""
touch "$TEST_DIR/.selftest-ok"

echo
echo "完成: $DIST/$NAME.tar.gz"
echo "SHA256: $SUM"
