"""
DE Arena: SQL & Python for Data Engineering
Interactive single-workspace learning playground powered by Streamlit, DuckDB, Pandas, and Pygments.
Features 4 comprehensive tracks covering SQL Foundations-to-Advanced, Python for Data Engineering,
Advanced Analytical & Warehouse SQL, and Streaming / API Ingestion.
"""

from __future__ import annotations

import streamlit as st
import pandas as pd
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import PythonLexer, SqlLexer

from curriculum import (
    ALL_LESSONS,
    LESSONS_BY_ID,
    TRACKS,
    Lesson,
    evaluate_python_lesson,
    evaluate_sql_lesson,
    is_sql_lesson,
)
from dataset import TABLE_METADATA, init_duckdb


st.set_page_config(
    page_title="DE Arena: SQL & Python for Data Engineering",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)


def _inject_custom_css() -> None:
    formatter = HtmlFormatter(style="monokai", noclasses=False)
    pygments_css = formatter.get_style_defs(".highlight")
    st.markdown(
        f"""
        <style>
        {pygments_css}
        .de-badge {{
            display: inline-block;
            padding: 0.2rem 0.65rem;
            border-radius: 999px;
            font-size: 0.78rem;
            font-weight: 600;
            margin-right: 0.5rem;
            background: #1e293b;
            color: #38bdf8;
            border: 1px solid #334155;
        }}
        .de-context-box {{
            background: linear-gradient(135deg, #0f172a 0%, #1e293b 100%);
            border-left: 4px solid #38bdf8;
            padding: 1rem 1.25rem;
            border-radius: 0.5rem;
            color: #f8fafc;
            margin-bottom: 1rem;
        }}
        .de-context-title {{
            font-weight: 700;
            color: #38bdf8;
            font-size: 0.9rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            margin-bottom: 0.35rem;
        }}
        .de-spec-banner {{
            background: #0f172a;
            border: 1px solid #334155;
            border-radius: 0.5rem;
            padding: 0.75rem 1rem;
            margin-bottom: 0.75rem;
            color: #e2e8f0;
        }}
        .highlight pre {{
            padding: 0.85rem 1rem;
            border-radius: 0.5rem;
            overflow-x: auto;
            font-size: 0.86rem;
            line-height: 1.45;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


def _render_pygments_code(code: str, language: str) -> None:
    """Render syntax-highlighted code using Pygments."""
    lexer = SqlLexer() if language == "sql" else PythonLexer()
    formatter = HtmlFormatter(style="monokai", noclasses=False)
    highlighted_html = highlight(code, lexer, formatter)
    st.markdown(highlighted_html, unsafe_allow_html=True)


def _get_duckdb_connection():
    if "duckdb_con" not in st.session_state:
        st.session_state["duckdb_con"] = init_duckdb()
    return st.session_state["duckdb_con"]


def _init_session_state() -> None:
    track_names = list(TRACKS.keys())
    if "completed_lessons" not in st.session_state:
        st.session_state["completed_lessons"] = set()
    if (
        "selected_track" not in st.session_state
        or st.session_state["selected_track"] not in TRACKS
    ):
        st.session_state["selected_track"] = track_names[0]
    if (
        "selected_lesson_id" not in st.session_state
        or st.session_state["selected_lesson_id"] not in LESSONS_BY_ID
    ):
        st.session_state["selected_lesson_id"] = TRACKS[track_names[0]][0].id
    for lesson in ALL_LESSONS:
        code_key = f"code_{lesson.id}"
        if code_key not in st.session_state:
            st.session_state[code_key] = lesson.starter_code


def _render_sidebar() -> Lesson:
    with st.sidebar:
        st.title("⚡ DE Arena")
        st.caption("Principal-Grade SQL & Python Playground for Data Engineers")

        completed_count = len(st.session_state["completed_lessons"])
        total_count = len(ALL_LESSONS)
        st.progress(
            completed_count / total_count,
            text=f"Mastery Progress: {completed_count} / {total_count} Modules",
        )

        st.divider()
        st.subheader("📚 Curriculum Syllabus (4 Tracks + Capstone)")

        track_names = list(TRACKS.keys())
        track = st.radio(
            "Select Learning Track",
            options=track_names,
            index=track_names.index(st.session_state["selected_track"]),
        )
        st.session_state["selected_track"] = track

        track_lessons = TRACKS[track]

        lesson_labels = {
            lesson.id: (
                f"{'✅' if lesson.id in st.session_state['completed_lessons'] else '🔹'} "
                f"{lesson.id} — {lesson.module}"
            )
            for lesson in track_lessons
        }

        current_id = st.session_state["selected_lesson_id"]
        if current_id not in lesson_labels:
            current_id = track_lessons[0].id
            st.session_state["selected_lesson_id"] = current_id

        chosen_id = st.radio(
            "Select Module Challenge",
            options=list(lesson_labels.keys()),
            format_func=lambda lid: lesson_labels[lid],
            index=list(lesson_labels.keys()).index(current_id),
        )
        st.session_state["selected_lesson_id"] = chosen_id

        st.divider()
        col_a, col_b = st.columns(2)
        with col_a:
            if st.button("🔄 Reset DB", width="stretch"):
                st.session_state["duckdb_con"] = init_duckdb()
                st.toast("In-memory DuckDB re-initialized!", icon="🦆")
        with col_b:
            if st.button("🧹 Reset Code", width="stretch"):
                st.session_state[f"code_{chosen_id}"] = LESSONS_BY_ID[
                    chosen_id
                ].starter_code
                st.rerun()

        st.caption(
            "Engine: **DuckDB In-Memory OLAP** + **Pandas Vector Runtime**"
        )

    return LESSONS_BY_ID[st.session_state["selected_lesson_id"]]


def _render_schema_inspector(con, relevant_tables: list[str]) -> None:
    st.subheader("🗄️ Live Warehouse Schema & Table Explorer")
    all_tables = ["users", "orders", "web_events", "pipeline_runs"]
    ordered_tables = relevant_tables + [
        t for t in all_tables if t not in relevant_tables
    ]

    tabs = st.tabs(
        [
            f"⭐ {t}" if t in relevant_tables else f"📄 {t}"
            for t in ordered_tables
        ]
    )

    for tab, table_name in zip(tabs, ordered_tables):
        with tab:
            meta = TABLE_METADATA[table_name]
            c1, c2 = st.columns([2, 3])
            with c1:
                st.markdown(f"**Role:** {meta['role']}")
                st.markdown(f"**Grain:** {meta['grain']}")
                st.caption(meta["description"])
                schema_df = con.execute(f"DESCRIBE {table_name}").df()[
                    ["column_name", "column_type", "null"]
                ]
                st.dataframe(
                    schema_df,
                    width="stretch",
                    hide_index=True,
                    height=210,
                )
            with c2:
                preview_df = con.execute(f"SELECT * FROM {table_name}").df()
                st.markdown(
                    f"**Live Sample Preview (`{len(preview_df)}` rows in DuckDB)**"
                )
                st.dataframe(
                    preview_df,
                    width="stretch",
                    hide_index=True,
                    height=265,
                )


def main() -> None:
    _inject_custom_css()
    _init_session_state()
    con = _get_duckdb_connection()
    lesson = _render_sidebar()

    is_sql = is_sql_lesson(lesson)
    lang = "sql" if is_sql else "python"

    # Header section
    if lesson.id.startswith("CAP-"):
        cap_ids = [l.id for l in TRACKS["Track 5: 🏆 Capstone Project — Lakehouse ETL"]]
        cap_done = sum(1 for cid in cap_ids if cid in st.session_state["completed_lessons"])
        if cap_done == len(cap_ids):
            st.success(
                "🏆 **DE Arena Capstone Completed!** You built a full Bronze → Silver → Gold Lakehouse pipeline in Python & DuckDB."
            )
        else:
            st.info(
                f"🏆 **Capstone Project Progress: {cap_done} / {len(cap_ids)} Stages Complete** — "
                "Complete Stage 1 (Bronze → Silver), Stage 2 (Silver → Gold SQL), and Stage 3 (Idempotent Orchestrator)."
            )

    st.markdown(
        f'<span class="de-badge">{lesson.track}</span>'
        f'<span class="de-badge">{lesson.module}</span>'
        f'<span class="de-badge">Difficulty: {lesson.difficulty}</span>'
        f'<span class="de-badge">Tables: {", ".join(lesson.relevant_tables)}</span>',
        unsafe_allow_html=True,
    )
    st.title(f"{lesson.id} — {lesson.title}")

    # Architectural DE Context Banner
    st.markdown(
        f"""
        <div class="de-context-box">
            <div class="de-context-title">🏗️ Why This Matters in Production Data Engineering</div>
            <div>{lesson.de_context}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    # Top split: Concept Breakdown vs Prompt Objective & Expected Output Shape
    left_col, right_col = st.columns([1.05, 1.0], gap="large")

    with left_col:
        with st.container(border=True):
            st.markdown(lesson.concept_markdown)

    with right_col:
        with st.container(border=True):
            st.subheader("🎯 Challenge Specification")
            st.markdown(
                f"""
                <div class="de-spec-banner">
                    <strong>🎯 Prompt Objective:</strong> {lesson.objective}<br><br>
                    <strong>📐 Expected Output Shape / Values:</strong> {lesson.expected_shape}
                </div>
                """,
                unsafe_allow_html=True,
            )
            st.markdown(lesson.prompt_markdown)

    # Interactive Toggles: Show Hint & Reveal Explanation
    tog_col1, tog_col2, _ = st.columns([1.2, 1.5, 2.3])
    with tog_col1:
        show_hint = st.toggle(
            "💡 Show Hint",
            value=False,
            key=f"toggle_hint_{lesson.id}",
        )
    with tog_col2:
        reveal_explanation = st.toggle(
            "📖 Reveal Explanation",
            value=False,
            key=f"toggle_explanation_{lesson.id}",
        )

    if show_hint:
        with st.container(border=True):
            st.markdown("#### 💡 Actionable Hints")
            for idx, hint in enumerate(lesson.hints, start=1):
                st.markdown(f"- **Hint {idx}:** {hint}")

    if reveal_explanation:
        with st.container(border=True):
            st.markdown("#### 📖 Architectural Walkthrough & Reference Solution")
            st.markdown(lesson.explanation_markdown)
            st.markdown("**Reference Solution Code:**")
            _render_pygments_code(lesson.solution_code, lang)

    # Schema Inspector
    with st.expander(
        f"🔍 Inspect DuckDB Warehouse Tables (Highlighted for {lesson.id}: {', '.join(lesson.relevant_tables)})",
        expanded=False,
    ):
        _render_schema_inspector(con, lesson.relevant_tables)

    st.divider()

    # Interactive Editor & Execution Engine
    ed_col, out_col = st.columns([1.05, 1.0], gap="large")
    code_key = f"code_{lesson.id}"

    with ed_col:
        st.subheader(
            f"💻 Interactive {'DuckDB SQL' if is_sql else 'Python Pipeline'} Editor"
        )

        btn_c1, btn_c2, btn_c3 = st.columns([1.4, 1.2, 1.0])
        with btn_c1:
            run_clicked = st.button(
                "▶️ Run Code",
                type="primary",
                width="stretch",
            )
        with btn_c2:
            load_sol_clicked = st.button(
                "✨ Load Solution",
                width="stretch",
            )
        with btn_c3:
            reset_clicked = st.button(
                "↩️ Starter Code",
                width="stretch",
            )

        if load_sol_clicked:
            st.session_state[code_key] = lesson.solution_code
            st.rerun()

        if reset_clicked:
            st.session_state[code_key] = lesson.starter_code
            st.rerun()

        user_code = st.text_area(
            label=f"Write your {lang.upper()} code below:",
            value=st.session_state[code_key],
            height=290,
            key=f"textarea_{lesson.id}",
        )
        st.session_state[code_key] = user_code

        with st.expander("🎨 Syntax-Highlighted Code View (Pygments)", expanded=True):
            _render_pygments_code(user_code, lang)

    with out_col:
        st.subheader("🧪 Instant Evaluation & Output Comparison")

        if run_clicked or f"last_result_{lesson.id}" not in st.session_state:
            if is_sql:
                passed, feedback, result_df = evaluate_sql_lesson(
                    lesson, user_code, con
                )
            else:
                passed, feedback, result_df = evaluate_python_lesson(
                    lesson, user_code
                )
            st.session_state[f"last_result_{lesson.id}"] = (
                passed,
                feedback,
                result_df,
            )
            if passed:
                st.session_state["completed_lessons"].add(lesson.id)

        passed, feedback, result_df = st.session_state[
            f"last_result_{lesson.id}"
        ]

        if passed:
            st.success(
                f"🎉 **Challenge {lesson.id} Passed!** All assertions verified."
            )
        else:
            st.warning(
                "🔍 **Assertions Pending / Action Required** — Click **▶️ Run Code** after completing your solution."
            )

        for msg in feedback:
            st.markdown(msg)

        res_tab1, res_tab2 = st.tabs(
            ["📊 Your Output DataFrame", "🎯 Expected Output Shape & Values"]
        )

        with res_tab1:
            if result_df is not None and isinstance(result_df, pd.DataFrame):
                m1, m2 = st.columns(2)
                m1.metric("Rows Returned", len(result_df))
                m2.metric("Columns", len(result_df.columns))
                st.dataframe(
                    result_df, width="stretch", hide_index=True
                )
            else:
                st.info("No DataFrame output produced yet. Fix any errors and click **▶️ Run Code**.")

        with res_tab2:
            if is_sql:
                expected_df = con.execute(lesson.solution_code).df()
            else:
                _, _, expected_df = evaluate_python_lesson(
                    lesson, lesson.solution_code
                )
            if expected_df is not None:
                e1, e2 = st.columns(2)
                e1.metric("Expected Rows", len(expected_df))
                e2.metric("Expected Columns", len(expected_df.columns))
                st.caption(f"**Expected Summary:** {lesson.expected_shape}")
                st.dataframe(
                    expected_df, width="stretch", hide_index=True
                )


if __name__ == "__main__":
    main()
