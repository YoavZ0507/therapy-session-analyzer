"""Profile the Python analysis path with fixed inputs and a mock model."""

import argparse
import cProfile
import hashlib
import pstats
import sys
from functools import partial
from pathlib import Path
from statistics import median
from timeit import Timer

from analysis_worker.analysis import analyze
from analysis_worker.llm import MockAnalysisModel
from shared.schemas import AnalysisJobMessage, Turn


def positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return number


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--turns", type=positive_int, default=300)
    parser.add_argument("--iterations", type=positive_int, default=50, help="analysis calls per timing sample")
    parser.add_argument("--repeat", type=positive_int, default=7, help="number of timing samples")
    parser.add_argument("--result", type=Path, help="write the synthetic analysis result as JSON")
    args = parser.parse_args()

    job = AnalysisJobMessage(
        job_id="profile-analysis", transcript_key="transcripts/profile-analysis.json", source_type="transcript",
        role_map={"Therapist": "therapist", "Client": "client"},
        youtube_url="https://www.youtube.com/watch?v=example&list=profile", excerpt_start_seconds=120,
    )
    turns = [
        Turn(
            id=f"t{index}", speaker="Client" if index % 2 == 0 else "Therapist",
            text=f"Synthetic turn {index}.", start_time=index * 2, end_time=index * 2 + 1,
        )
        for index in range(args.turns)
    ]
    run_analysis = partial(analyze, job, turns, MockAnalysisModel())
    result = run_analysis().model_dump_json().encode("utf-8")
    if args.result is not None:
        args.result.write_bytes(result)

    times = Timer(run_analysis).repeat(repeat=args.repeat, number=args.iterations)
    print(f"Python {sys.version.split()[0]} | {args.turns} turns | {args.repeat} samples of {args.iterations} runs")
    print(f"Result SHA-256: {hashlib.sha256(result).hexdigest()}")
    print(f"Median per run without profiler: {median(times) * 1000 / args.iterations:.3f} ms")

    with cProfile.Profile() as profile:
        for _ in range(args.iterations):
            run_analysis()
    stats = pstats.Stats(profile).strip_dirs().sort_stats(pstats.SortKey.CUMULATIVE)
    stats.print_stats(20)


if __name__ == "__main__":
    main()
