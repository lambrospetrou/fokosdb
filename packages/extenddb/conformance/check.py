"""Compares a JUnit report of the ExtendDB suite with the failures that are expected.

A test can fail in two cases. Its message has a refusal of the FokosDB backend, for a feature that the
backend does not support. Or `expected-failures.txt` names it, with a reason. Each other failure, and
each named test that passes, is an error.
"""

import collections
import pathlib
import re
import sys
import xml.etree.ElementTree as ElementTree

REFUSAL = re.compile(r"The FokosDB backend does not support ([a-z]+(?: secondary)?(?: indexes| snapshots| to live)?)")


def main(report: str) -> int:
    lines = pathlib.Path(__file__).with_name("expected-failures.txt").read_text().splitlines()
    expected = {line for line in lines if line and not line.startswith("#")}

    counts: collections.Counter[str] = collections.Counter()
    unexpected, passed = [], set()
    for case in ElementTree.parse(report).iter("testcase"):
        name = f"{case.get('classname')}::{case.get('name')}"
        failures = [part for part in case if part.tag in ("failure", "error")]
        if not failures:
            counts["skipped" if case.find("skipped") is not None else "passed"] += 1
            passed.add(name)
            continue
        text = " ".join(f"{part.get('message')} {part.text}" for part in failures)
        if refusal := REFUSAL.search(text):
            counts[f"not supported: {refusal[1]}"] += 1
        elif name in expected:
            counts["named in expected-failures.txt"] += 1
        else:
            message = (failures[0].get('message') or '').split('\n')[0]
            unexpected.append(f"{name}\n    {message[:300]}")

    for reason, count in counts.most_common():
        print(f"{count:5} {reason}")
    fixed = sorted(expected & passed)
    for title, names in (("Unexpected failures", unexpected), ("Expected failures that pass", fixed)):
        if names:
            print(f"\n{title}: {len(names)}")
            print("\n".join(names))
    return 1 if unexpected or fixed or not counts else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
