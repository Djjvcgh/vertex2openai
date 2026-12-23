import os
import sys
from pathlib import Path


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        raise FileNotFoundError(f"找不到配置文件：{env_path}")
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        if key:
            os.environ[key] = value


def main() -> None:
    root_dir = Path(__file__).resolve().parent
    load_env_file(root_dir / "config.env")

    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "8050"))
    raw_keys = os.environ.get("VERTEX_EXPRESS_API_KEY", "")
    key_count = len([k for k in raw_keys.split(",") if k.strip()])

    print("=" * 45)
    print(f"已加载 Express Key 数量: {key_count}")
    print(f"代理地址: {os.environ.get('HTTPS_PROXY', '未设置')}")
    print(f"酒馆请填写 Base URL: http://{host}:{port}/v1")
    print(f"中转监控面板: http://{host}:{port}/dashboard")
    print(f"酒馆请填写 API Key : {os.environ.get('API_KEY', '')}")
    print("=" * 45)

    app_dir = root_dir / "app"
    os.chdir(app_dir)
    sys.path.insert(0, str(app_dir))

    import uvicorn
    uvicorn.run("main:app", host=host, port=port)


if __name__ == "__main__":
    main()
