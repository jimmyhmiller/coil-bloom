"""Compare guest declarations with every result of the executed finite Coil surface."""
import argparse
import re
from pathlib import Path


def declaration(path):
    source = re.sub(r"#[^\r\n]*", "", path.read_text())
    declaration_pattern = (
        r"\s*lattice\s+([A-Za-z_]\w*)\s*\{\s*values\s+(\d+)\s*;"
        r"\s*bottom\s+(\d+)\s*;\s*((?:join\s+(?:\d+\s*)+;\s*)+)\}\s*"
    )
    match = re.fullmatch(declaration_pattern, source, re.ASCII)
    if match is None:
        raise ValueError(f"invalid declaration in {path}")
    name, size, bottom, body = match.groups()
    size, bottom = int(size), int(bottom)
    rows = [list(map(int, row.split())) for row in re.findall(r"join\s+([^;]+);", body)]
    if not (
        1 <= size <= 16
        and 0 <= bottom < size
        and len(rows) == size
        and all(len(row) == size for row in rows)
        and all(0 <= cell < size for row in rows for cell in row)
    ):
        raise ValueError(f"invalid carrier or table in {path}")
    return name, size, bottom, rows


def observations(name, size, bottom, table):
    yield ("lattice", name), (size, bottom)
    yield ("fold", name, 0), bottom
    for x in range(size):
        for y in range(size):
            yield ("join", name, x, y), table[x][y]
            for z in range(size):
                yield ("fold", name, 3, x, y, z), table[table[x][y]][z]


def read_runtime(path):
    observed = {}
    for line in path.read_text().splitlines():
        tag, name, *numbers = line.split()
        values = tuple(map(int, numbers))
        if tag == "lattice" and len(values) == 2:
            key, result = (tag, name), values
        elif (tag == "join" and len(values) == 3) or (
            tag == "fold" and values and values[0] in (0, 3) and len(values) == values[0] + 2
        ):
            key, result = (tag, name, *values[:-1]), values[-1]
        else:
            raise ValueError(f"unexpected runtime observation {line!r}")
        if key in observed:
            raise ValueError(f"duplicate runtime observation {key!r}")
        observed[key] = result
    return observed


def check_laws(name, size, bottom, observed):
    def join(a, b):
        return observed["join", name, a, b]

    for a in range(size):
        if join(bottom, a) != a or join(a, bottom) != a:
            raise ValueError(f"{name}: invalid bottom at {a}")
        if join(a, a) != a:
            raise ValueError(f"{name}: nonidempotent at {a}")
        for b in range(size):
            if join(a, b) != join(b, a):
                raise ValueError(f"{name}: noncommutative at {(a, b)}")
            for c in range(size):
                if join(join(a, b), c) != join(a, join(b, c)):
                    raise ValueError(f"{name}: nonassociative at {(a, b, c)}")


def lean_certificate(name, size, observed):
    bottom = observed["lattice", name][1]
    matrix = ",\n  ".join(
        "#v[" + ", ".join(str(observed["join", name, x, y]) for y in range(size)) + "]"
        for x in range(size)
    )
    return f"""
namespace {name}

def bottom : Fin {size} := {bottom}

def table : Vector (Vector (Fin {size}) {size}) {size} := #v[
  {matrix}]

def join (a b : Fin {size}) : Fin {size} := table[a.val][b.val]

theorem laws : Bloom.Laws bottom join := by
  constructor <;> decide

theorem replay (inputs : List (Fin {size})) :
    Bloom.mergeFrom join (Bloom.merge bottom join inputs) inputs =
    Bloom.merge bottom join inputs :=
  Bloom.replay_idempotent laws inputs

end {name}

#print axioms {name}.laws
#print axioms {name}.replay
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("guests", type=Path, nargs="+")
    parser.add_argument("--lean-certificate", type=Path)
    args = parser.parse_args()
    observed = read_runtime(args.runtime)
    expected = {}
    declarations = [declaration(guest) for guest in args.guests]
    names = [declaration[0] for declaration in declarations]
    if len(set(names)) != len(names):
        raise ValueError("duplicate lattice name")
    for guest in declarations:
        expected.update(observations(*guest))
    if observed != expected:
        for key in sorted(observed.keys() | expected.keys()):
            if observed.get(key) != expected.get(key):
                raise ValueError(f"{key!r}: runtime {observed.get(key)!r}, reference {expected.get(key)!r}")
    for name, size, bottom, _ in declarations:
        check_laws(name, size, bottom, observed)
    if args.lean_certificate:
        args.lean_certificate.write_text("import Semantics\n" + "".join(
            lean_certificate(name, size, observed) for name, size, _, _ in declarations
        ))
    print(f"Validated {len(observed)} observations and exhaustive bottom/ACI across {', '.join(names)}")



if __name__ == "__main__":
    main()
