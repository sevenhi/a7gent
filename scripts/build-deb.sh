#!/usr/bin/env bash
# a7gent Deb 打包脚本
#
# 用法:
#   ./scripts/build-deb.sh
#
# 前置:
#   target/release/a7gent 已构建（可先跑 ./scripts/release.sh）；
#   未构建时脚本会自己 cargo build --release --locked。
#
# 产物:
#   dist/a7gent_<version>_<arch>.deb
#   dist/SHA256SUMS.deb
#
# 安装:
#   sudo apt install ./dist/a7gent_<version>_<arch>.deb
#   # 或
#   sudo dpkg -i ./dist/a7gent_<version>_<arch>.deb
#
# 桌面集成:
#   packaging/ 存在时，随包安装 /usr/bin/a7gent-web（启动器脚本）、
#   /usr/share/applications/a7gent.desktop 与 hicolor 图标；
#   点击应用菜单的 a7gent 即启动本地 serve 并打开浏览器。
#
# glibc 说明:
#   二进制动态链接构建机的 glibc，Depends 的 libc6 下限从产物符号自动推导。
#   目标机更旧时改用 musl 静态目标重打（见 scripts/release.sh 头部）。
#
# 不做: 签名、仓库、多架构矩阵。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

fail() { echo "build-deb.sh: $*" >&2; exit 1; }

command -v dpkg-deb >/dev/null || fail "未找到 dpkg-deb（Debian/Ubuntu 需要 dpkg-dev）"

VERSION="$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)"
[ -n "$VERSION" ] || fail "无法从 Cargo.toml 读取 version"

HOST_ARCH="$(dpkg --print-architecture)"
case "$HOST_ARCH" in
    amd64|arm64) DEB_ARCH="$HOST_ARCH" ;;
    *) fail "暂不支持的架构: $HOST_ARCH" ;;
esac

BIN="target/release/a7gent"
if [ ! -x "$BIN" ]; then
    command -v cargo >/dev/null || fail "未找到 cargo，且 $BIN 不存在"
    echo "==> $BIN 不存在，先执行 cargo build --release"
    cargo build --release --locked
fi

NAME="a7gent_${VERSION}_${DEB_ARCH}"
STAGE="$ROOT/dist/deb/$NAME"
DEB="$ROOT/dist/$NAME.deb"

echo "==> 组装 $STAGE"
rm -rf "$STAGE" "$DEB"
mkdir -p "$STAGE/DEBIAN" \
         "$STAGE/usr/bin" \
         "$STAGE/usr/share/doc/a7gent"

install -m 0755 "$BIN" "$STAGE/usr/bin/a7gent"
install -m 0644 README.md CHANGELOG.md LICENSE "$STAGE/usr/share/doc/a7gent/"
cp "$STAGE/usr/share/doc/a7gent/LICENSE" "$STAGE/usr/share/doc/a7gent/copyright"
if [ -d examples ]; then
    cp -R examples "$STAGE/usr/share/doc/a7gent/examples"
fi

# 桌面集成：启动器脚本 + .desktop + 图标（点击应用菜单图标即打开 Web 界面）
if [ -d packaging ]; then
    install -m 0755 packaging/a7gent-web "$STAGE/usr/bin/a7gent-web"
    install -d "$STAGE/usr/share/applications" \
               "$STAGE/usr/share/icons/hicolor/scalable/apps"
    install -m 0644 packaging/a7gent.desktop "$STAGE/usr/share/applications/a7gent.desktop"
    install -m 0644 packaging/a7gent.svg \
        "$STAGE/usr/share/icons/hicolor/scalable/apps/a7gent.svg"
fi

INSTALLED_SIZE="$(du -sk "$STAGE" | cut -f1)"
MAINTAINER="$(git log -1 --format='%an <%ae>' 2>/dev/null || true)"
[ -n "$MAINTAINER" ] || MAINTAINER="a7gent <a7gent@local>"

# 从动态符号表取最高 GLIBC_ 版本作为 libc6 下限；取不到时退回 2.36。
GLIBC_MIN="$(objdump -T "$BIN" 2>/dev/null \
    | grep -o 'GLIBC_[0-9.]*' \
    | sed 's/^GLIBC_//' \
    | sort -V \
    | tail -n 1)"
[ -n "$GLIBC_MIN" ] || GLIBC_MIN="2.36"
echo "    产物 glibc 下限: $GLIBC_MIN"

cat >"$STAGE/DEBIAN/control" <<EOF
Package: a7gent
Version: $VERSION
Section: devel
Priority: optional
Architecture: $DEB_ARCH
Maintainer: $MAINTAINER
Installed-Size: $INSTALLED_SIZE
Depends: libc6 (>= $GLIBC_MIN), libgcc-s1
Homepage: https://github.com/sevenhi/a7gent
Description: Workflow-driven multi-agent orchestration with gated execution
 a7gent is a workflow-driven multi-agent workbench. Given a goal, it
 selects a workflow, builds a task graph, and dispatches agents under
 preview, intervention and acceptance gates.
 .
 Core is the only writer of run state: agents submit evidence and gate
 evaluation decides success, so crashes, forgeries and retries cannot
 pollute state.
EOF
chmod 0644 "$STAGE/DEBIAN/control"

echo "==> 生成 $DEB"
dpkg-deb --root-owner-group --build "$STAGE" "$DEB" >/dev/null
dpkg-deb --info "$DEB"

echo "==> 校验包内容"
dpkg-deb --contents "$DEB"

echo "==> 解包自测"
TEST_DIR="$(mktemp -d)"
cleanup() { rm -rf "$TEST_DIR"; }
trap cleanup EXIT
dpkg-deb --extract "$DEB" "$TEST_DIR"
got="$("$TEST_DIR/usr/bin/a7gent" --version)"
[ "$got" = "a7gent $VERSION" ] || fail "--version 输出不符: $got"
echo "    --version: $got"
[ -f "$TEST_DIR/usr/share/doc/a7gent/README.md" ] || fail "缺少 README.md"
[ -f "$TEST_DIR/usr/share/doc/a7gent/CHANGELOG.md" ] || fail "缺少 CHANGELOG.md"
if [ -d packaging ]; then
    [ -x "$TEST_DIR/usr/bin/a7gent-web" ] || fail "缺少桌面启动器 a7gent-web"
    [ -f "$TEST_DIR/usr/share/applications/a7gent.desktop" ] || fail "缺少 a7gent.desktop"
    [ -f "$TEST_DIR/usr/share/icons/hicolor/scalable/apps/a7gent.svg" ] || fail "缺少图标 a7gent.svg"
    bash -n "$TEST_DIR/usr/bin/a7gent-web" || fail "a7gent-web 语法错误"
    grep -q "^Exec=/usr/bin/a7gent-web$" "$TEST_DIR/usr/share/applications/a7gent.desktop" \
        || fail "a7gent.desktop 的 Exec 不符"
fi

SUM="$(sha256sum "$DEB" | cut -d' ' -f1)"
{
    echo "# a7gent $VERSION deb 发布产物"
    echo "# 构建时间: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    echo "# 构建机 libc: $(ldd --version 2>/dev/null | head -n 1 || echo 未知)"
    echo "$SUM  $NAME.deb"
} >"$ROOT/dist/SHA256SUMS.deb"

echo
echo "完成: $DEB"
echo "SHA256: $SUM"
echo "安装: sudo apt install \"$DEB\""
