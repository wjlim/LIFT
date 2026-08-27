#!/usr/bin/env python3
"""Cap reads per region when writing CRAM (limit max reads per genomic window).

Use this before running pipelines to avoid OOM in high-coverage regions.
Input CRAM must be coordinate-sorted (e.g. samtools sort).

Usage (CLI):
  python subsample_cap_per_region.py input.cram -o output.cram -T ref.fasta \\
      [--max-reads 1500] [--window 500] [--threads 4]
  samtools index output.cram

Usage (importable):
  from subsample_cap_per_region import cap_reads
  kept, skipped = cap_reads("in.cram", "out.cram", "ref.fasta",
                            max_reads=1500, window=500, threads=4)

Requires: pysam
"""

import argparse
import sys


def cap_reads(
    input_cram: str,
    output_cram: str,
    reference: str,
    *,
    max_reads: int = 1500,
    window: int = 500,
    threads: int = 4,
) -> tuple[int, int]:
    """Cap reads per genomic window and write to output CRAM.

    Returns (kept, skipped) read counts.
    """
    try:
        import pysam
    except ImportError:
        sys.exit("Error: pysam required. Run: conda install -c conda-forge pysam")

    kept = 0
    skipped = 0

    with pysam.AlignmentFile(input_cram, "rc", reference_filename=reference) as inf:
        with pysam.AlignmentFile(
            output_cram,
            "wc",
            reference_filename=reference,
            threads=threads,
            header=inf.header,
        ) as outf:
            current_ref = None
            current_bin = None
            count = 0

            for read in inf:
                if read.is_unmapped:
                    outf.write(read)
                    kept += 1
                    continue

                ref = read.reference_name
                pos = read.reference_start
                bin_start = (pos // window) * window

                if (ref, bin_start) != (current_ref, current_bin):
                    current_ref, current_bin = ref, bin_start
                    count = 0

                if count < max_reads:
                    outf.write(read)
                    count += 1
                    kept += 1
                else:
                    skipped += 1

    return kept, skipped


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

    kept, skipped = cap_reads(
        args.input_cram,
        args.output,
        args.reference,
        max_reads=args.max_reads,
        window=args.window,
        threads=args.threads,
    )
    print(f"Kept {kept} reads, skipped {skipped} (cap {args.max_reads} per {args.window} bp window).")
    print("Run: samtools index", args.output)


if __name__ == "__main__":
    main()