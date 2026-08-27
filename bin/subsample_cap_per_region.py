#!/usr/bin/env python3
"""
Cap reads per region when writing CRAM (limit max reads per genomic window).
Use this before running pipelines to avoid OOM in high-coverage regions.

Input CRAM must be coordinate-sorted (e.g. samtools sort).

Usage:
  python subsample_cap_per_region.py input.cram -o output.cram -T ref.fasta \\
      [--max-reads 1500] [--window 500] [--threads 4]
  samtools index output.cram

Requires: pysam
"""

import argparse
import sys


def main():
    ap = argparse.ArgumentParser(
        description="Cap reads per region when writing CRAM (to avoid OOM in high-coverage regions)."
    )
    ap.add_argument("input_cram", help="Input CRAM path")
    ap.add_argument("-o", "--output", required=True, help="Output CRAM path")
    ap.add_argument("-T", "--reference", required=True, help="Reference FASTA (for CRAM)")
    ap.add_argument(
        "--max-reads",
        type=int,
        default=1500,
        help="Max reads per window (default: 1500, matches DeepVariant --max-reads-per-region)",
    )
    ap.add_argument(
        "--window",
        type=int,
        default=500,
        help="Window size in bp for counting (default: 500). Smaller = stricter cap per locus.",
    )
    ap.add_argument("--threads", type=int, default=4, help="Threads for encoding (default: 4)")
    args = ap.parse_args()

    try:
        import pysam
    except ImportError:
        sys.exit("Error: pysam required. Run: conda install -c conda-forge pysam")

    with pysam.AlignmentFile(args.input_cram, "rc", reference_filename=args.reference) as inf:
        with pysam.AlignmentFile(
            args.output,
            "wc",
            reference_filename=args.reference,
            threads=args.threads,
            header=inf.header,
        ) as outf:
            current_ref = None
            current_bin = None
            count = 0
            kept = 0
            skipped = 0

            for read in inf:
                if read.is_unmapped:
                    outf.write(read)
                    kept += 1
                    continue

                ref = read.reference_name
                pos = read.reference_start
                bin_start = (pos // args.window) * args.window

                if (ref, bin_start) != (current_ref, current_bin):
                    current_ref, current_bin = ref, bin_start
                    count = 0

                if count < args.max_reads:
                    outf.write(read)
                    count += 1
                    kept += 1
                else:
                    skipped += 1

    print(f"Kept {kept} reads, skipped {skipped} (cap {args.max_reads} per {args.window} bp window).")
    print("Run: samtools index", args.output)


if __name__ == "__main__":
    main()