import subprocess
import sys
import platform
from pathlib import Path


def run() -> None:

    bin_name = "sql-infer-linux"
    if platform.system() == "Windows":
        bin_name = "sql-infer-win.exe"
    elif platform.system() == "Darwin":
        bin_name = (
            "sql-infer-macos-x64"
            if platform.machine() == "x86_64"
            else "sql-infer-macos"
        )
    bin_dir = Path(__file__).parent / Path("bin")
    binary = Path(bin_dir) / Path(bin_name)
    if not Path(binary).exists():
        print(f"Sql Infer binary not found in {bin_dir} {bin_name}", file=sys.stderr)
        sys.exit(1)
    sys.exit(subprocess.call([binary, *sys.argv[1:]]))
