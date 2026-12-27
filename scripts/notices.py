"""Collect upstream notices from the exact locked crates used for this target."""
import json
from pathlib import Path
import subprocess
import sys

target = sys.argv[1]
metadata = json.loads(subprocess.check_output([
    "cargo", "metadata", "--locked", "--format-version", "1",
    "--filter-platform", target
]))
tree = subprocess.check_output([
    "cargo", "tree", "--locked", "--target", target, "--edges", "normal,build",
    "--prefix", "none", "--format", "{p}"
], text=True)
# Cargo appends annotations such as "(proc-macro)" and "(*)" to identifiers.
used = {" ".join(line.split()[:2]) for line in tree.splitlines()}
used.discard("quicx_native v" + next(p["version"] for p in metadata["packages"]
                                     if p["name"] == "quicx_native"))
texts = {}
print("Quicx native dependencies for", target)
for package in metadata["packages"]:
    title = package["name"] + " v" + package["version"]
    if title not in used:
        continue
    used.remove(title)
    root = Path(package["manifest_path"]).parent
    files = sorted(p for p in root.iterdir() if p.name.lower().startswith(
        ("license", "notice", "copying", "copyright")) and p.is_file())
    if not files and package["name"] in ("rustler", "rustler_codegen"):
        # Dual-licensed. Cargo excludes the workspace-level license files.
        rustls = next(p for p in metadata["packages"] if p["name"] == "rustls")
        files = [Path(rustls["manifest_path"]).parent / "LICENSE-APACHE"]
    header = None
    if not files and package["name"] == "qlog":
        # The crate only carries its license as a source header.
        lines = (root / "src/lib.rs").read_text().split("\n\n", 1)[0].splitlines()
        header = "\n".join(line.removeprefix("//").removeprefix(" ") for line in lines)
        if not header.startswith("Copyright") or "Redistribution" not in header:
            raise RuntimeError("Review the license header of " + title)
        texts.setdefault(header.strip(), []).append(title)
    if not files and not header:
        raise RuntimeError("Review missing notices for " + title)
    print(title, package["license"], package.get("repository") or "")
    for path in files:
        texts.setdefault(path.read_text(errors="replace").strip(), []).append(title)
if used:
    raise RuntimeError(f"Unmatched dependencies: {sorted(used)}")
for text, names in texts.items():
    print("\n" + ", ".join(names) + "\n\n" + text)
