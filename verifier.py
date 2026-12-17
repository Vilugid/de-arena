"""
Automated verification suite for DE Arena.
Tests DuckDB initialization, sample dataset export, and all 4 tracks (13 SQL & Python modules).
"""

from __future__ import annotations

from pathlib import Path
import sys

from curriculum import (
    ALL_LESSONS,
    TRACKS,
    evaluate_python_lesson,
    evaluate_sql_lesson,
    is_sql_lesson,
)
from dataset import export_sample_dataset, init_duckdb


def run_verification() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    out_file = export_sample_dataset(
        Path(__file__).parent / "sample_challenge_dataset.json"
    )
    print(f"[OK] Exported sample challenge dataset -> {out_file}")

    con = init_duckdb()
    for tbl in ["users", "orders", "web_events", "pipeline_runs"]:
        cnt = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
        assert cnt > 0, f"Table {tbl} is empty!"
        print(f"[OK] DuckDB table '{tbl}' initialized with {cnt} rows.")

    assert len(TRACKS) == 5, f"Expected 5 tracks, got {len(TRACKS)}"

    for track_name, lessons in TRACKS.items():
        print(f"\n=== Verifying {track_name} ({len(lessons)} Modules) ===")
        for lesson in lessons:
            assert lesson.objective, f"{lesson.id} missing objective"
            assert lesson.expected_shape, f"{lesson.id} missing expected_shape"
            assert lesson.explanation_markdown, f"{lesson.id} missing explanation_markdown"
            assert lesson.hints, f"{lesson.id} missing hints"

            if is_sql_lesson(lesson):
                s_pass, s_fb, _ = evaluate_sql_lesson(
                    lesson, lesson.starter_code, con
                )
                assert not s_pass, f"{lesson.id} starter code unexpectedly passed!"
                r_pass, r_fb, df = evaluate_sql_lesson(
                    lesson, lesson.solution_code, con
                )
                assert r_pass, f"{lesson.id} solution failed: {r_fb}"
                print(
                    f"[PASS] {lesson.id} ({lesson.module}) -> {len(df)} rows x {len(df.columns)} cols | {r_fb[0]}"
                )
            else:
                s_pass, s_fb, _ = evaluate_python_lesson(
                    lesson, lesson.starter_code
                )
                assert not s_pass, f"{lesson.id} starter code unexpectedly passed!"
                r_pass, r_fb, df = evaluate_python_lesson(
                    lesson, lesson.solution_code
                )
                assert r_pass, f"{lesson.id} solution failed: {r_fb}"
                print(
                    f"[PASS] {lesson.id} ({lesson.module}) -> {len(df)} rows x {len(df.columns)} cols | {r_fb[-1]}"
                )

    print(
        f"\nAll {len(ALL_LESSONS)} modules across {len(TRACKS)} DE Arena tracks verified successfully!"
    )


if __name__ == "__main__":
    try:
        run_verification()
    except Exception as exc:
        print(f"[FAIL] Verification error: {exc}", file=sys.stderr)
        sys.exit(1)
