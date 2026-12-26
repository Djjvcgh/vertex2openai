#!/data/data/com.termux/files/usr/bin/bash
set -eu

source_dir="$(cd "$(dirname "$0")/tavern-recovery" && pwd -P)"
root="${1:-}"
if [ -z "$root" ]; then
    for candidate in "$HOME/SillyTavern" "$HOME/sillytavern" "$HOME/SillyTavern-Launcher/SillyTavern" "$HOME"/*; do
        if [ -f "$candidate/public/scripts/openai.js" ] && [ -f "$candidate/public/scripts/events.js" ]; then
            root="$candidate"
            break
        fi
    done
fi
if [ -z "$root" ] || [ ! -f "$root/public/scripts/events.js" ] || [ ! -f "$root/public/scripts/openai.js" ]; then
    echo '没找到酒馆，请指定安装目录，例如 bash install_tavern.sh ~/SillyTavern' >&2
    exit 1
fi
dest="$root/public/scripts/extensions/third-party/vertex-recovery"
if [ -L "$dest" ] && [ "$(readlink "$dest")" = "$source_dir" ]; then
    echo '断线恢复扩展已就绪。'
elif [ -d "$dest" ] && cmp -s "$source_dir/index.js" "$dest/index.js" && cmp -s "$source_dir/live.js" "$dest/live.js" && cmp -s "$source_dir/restore.js" "$dest/restore.js" && cmp -s "$source_dir/mvu.js" "$dest/mvu.js" && cmp -s "$source_dir/manifest.json" "$dest/manifest.json"; then
    echo '断线恢复扩展的文件已存在且版本相同。'
elif [ -e "$dest" ] || [ -L "$dest" ]; then
    echo "目标已存在，未覆盖 $dest" >&2
    exit 1
else
    mkdir -p "$(dirname "$dest")"
    ln -s "$source_dir" "$dest"
    echo "已安装断线恢复扩展到 $dest"
fi
echo '启动中转后刷新酒馆页面。'
if [ -L "$dest" ]; then
    echo '以后更新中转即可同步更新扩展。'
else
    echo '当前环境使用文件副本，后续需单独更新扩展。'
fi
