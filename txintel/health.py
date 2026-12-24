import sys
from urllib.request import urlopen


def main():
    port = int(sys.argv[1])
    path = sys.argv[2] if len(sys.argv) > 2 else "/health"
    with urlopen(f"http://127.0.0.1:{port}{path}", timeout=3) as response:
        if response.status != 200:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
