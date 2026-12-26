"""Generate the analyzer's punctuation table from Unicode 16.0.0 UCD."""

import argparse
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ucd_file", type=Path, help="official DerivedGeneralCategory.txt")
    parser.add_argument("output", type=Path, help="generated C++ include file")
    args = parser.parse_args()

    lines = args.ucd_file.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != "# DerivedGeneralCategory-16.0.0.txt":
        parser.error("expected Unicode 16.0.0 DerivedGeneralCategory.txt")

    punctuation = []
    for line in lines:
        record = line.partition("#")[0].strip()
        if not record:
            continue
        codepoints, category = (field.strip() for field in record.split(";"))
        if category.startswith("P"):
            first, _, last = codepoints.partition("..")
            punctuation.append((int(first, 16), int(last or first, 16)))

    ranges = []
    for first, last in sorted(punctuation):
        if ranges and first == ranges[-1][1] + 1:
            ranges[-1] = (ranges[-1][0], last)
        else:
            ranges.append((first, last))

    with args.output.open("w", encoding="ascii", newline="\n") as out:
        out.write("// SPDX-FileCopyrightText: 2024 Unicode, Inc.\n")
        out.write("// SPDX-License-Identifier: Unicode-3.0\n")
        out.write("// Generated from Unicode 16.0.0 DerivedGeneralCategory.txt. See LICENSE and README.md.\n\n")
        out.write("#ifndef JIEBA_UNICODE_PUNCTUATION_16_0_0_H\n#define JIEBA_UNICODE_PUNCTUATION_16_0_0_H\n\n")
        out.write("constexpr RuneRange PUNCTUATION[] = {\n")
        for idx in range(0, len(ranges), 4):
            entries = ", ".join(f"{{0x{first:X}, 0x{last:X}}}" for first, last in ranges[idx:idx + 4])
            out.write(f"    {entries},\n")
        out.write("};\n\n#endif\n")


if __name__ == "__main__":
    main()
