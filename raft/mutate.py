"""Build a test-only copy of the Raft kernel with the current-term guest premise deleted."""
import json
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent


def build(output, coil):
    copy = output / "raft-mutant-package"
    copy.mkdir()
    manifest = (HERE / "Coil.toml").read_text()
    for relative in ("..", "../rules", "../../lang-kit"):
        manifest = manifest.replace(f'path = "{relative}"', "path = " + json.dumps(str((HERE / relative).resolve())))
    (copy / "Coil.toml").write_text(manifest)
    shutil.copyfile(HERE / "core.coil", copy / "core.coil")
    rules = (HERE / "commit.rules").read_text()
    premise = ", current(index)."
    if rules.count(premise) != 1:
        raise ValueError("expected exactly one current-term premise")
    (copy / "commit.rules").write_text(rules.replace(premise, "."))
    subprocess.run([coil, "build", "core.coil", "--shared", "--release",
                    "-o", str(output / "raft-mutant")], cwd=copy, check=True)


if __name__ == "__main__":
    build(Path(sys.argv[1]).resolve(), sys.argv[2])
