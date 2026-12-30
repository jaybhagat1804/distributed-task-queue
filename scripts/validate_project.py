
import json
import subprocess
import sys

from datetime import UTC, datetime
from pathlib import Path
from typing import Final
from xml.etree import ElementTree


PROJECT_ROOT: Final[Path] = (
    Path(__file__).resolve().parents[1]
)

VALIDATION_ROOT: Final[Path] = (
    PROJECT_ROOT
    / "artifacts"
    / "validation"
)

MIN_STATEMENT_COVERAGE: Final[float] = 93.0

MIN_BRANCH_COVERAGE: Final[float] = 80.0

MIN_OVERALL_COVERAGE: Final[float] = 90.0

MIN_TEST_COUNT: Final[int] = 319


def print_section(
    title: str,
) -> None:

    print(
        "\n" + "=" * 60,
        flush=True,
    )

    print(
        title,
        flush=True,
    )

    print(
        "=" * 60,
        flush=True,
    )


def execute_command(
    command: list[str],
) -> int:

    print(
        "\nExecuting:",
        " ".join(command),
        flush=True,
    )

    completed = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        check=False,
    )

    return completed.returncode


def create_report_directory() -> Path:

    timestamp = datetime.now(
        UTC
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    directory = (
        VALIDATION_ROOT
        / timestamp
    )

    directory.mkdir(
        parents=True,
        exist_ok=False,
    )

    return directory


def run_dependency_check() -> int:

    print_section(
        "STEP 1: DEPENDENCY VALIDATION"
    )

    return execute_command(
        [
            sys.executable,
            "-m",
            "pip",
            "check",
        ]
    )


def run_regression_tests(
    report_directory: Path,
) -> int:

    print_section(
        "STEP 2: REGRESSION AND COVERAGE TESTING"
    )

    coverage_json = (
        report_directory
        / "coverage.json"
    )

    coverage_html = (
        report_directory
        / "htmlcov"
    )

    junit_report = (
        report_directory
        / "junit.xml"
    )

    return execute_command(
        [
            sys.executable,
            "-m",
            "pytest",
            "--strict-markers",
            "--cov",
            "--cov-config=.coveragerc",
            "--cov-report=term-missing",
            f"--cov-report=html:{coverage_html}",
            f"--cov-report=json:{coverage_json}",
            f"--junitxml={junit_report}",
            "-q",
        ]
    )


def load_test_summary(
    report_directory: Path,
) -> dict:

    junit_path = (
        report_directory
        / "junit.xml"
    )

    root = ElementTree.parse(
        junit_path
    ).getroot()

    test_cases = list(
        root.iter("testcase")
    )

    failures = sum(
        case.find("failure") is not None
        for case in test_cases
    )

    errors = sum(
        case.find("error") is not None
        for case in test_cases
    )

    skipped = sum(
        case.find("skipped") is not None
        for case in test_cases
    )

    passed = sum(
        case.find("failure") is None
        and case.find("error") is None
        and case.find("skipped") is None
        for case in test_cases
    )

    return {
        "total": len(test_cases),
        "passed": passed,
        "failed": failures,
        "errors": errors,
        "skipped": skipped,
    }


def load_coverage_summary(
    report_directory: Path,
) -> dict:

    coverage_path = (
        report_directory
        / "coverage.json"
    )

    with coverage_path.open(
        encoding="utf-8"
    ) as file:

        totals = json.load(file)["totals"]

    statements = totals[
        "num_statements"
    ]

    covered_statements = totals[
        "covered_lines"
    ]

    branches = totals[
        "num_branches"
    ]

    covered_branches = totals[
        "covered_branches"
    ]

    statement_coverage = (
        100.0 * covered_statements / statements
        if statements
        else 0.0
    )

    branch_coverage = (
        100.0 * covered_branches / branches
        if branches
        else 0.0
    )

    return {
        "total_statements": statements,
        "covered_statements": covered_statements,
        "statement_coverage": statement_coverage,
        "total_branches": branches,
        "covered_branches": covered_branches,
        "branch_coverage": branch_coverage,
        "overall_coverage": totals["percent_covered"],
    }


def evaluate_quality_gates(
    tests: dict,
    coverage: dict,
) -> list[str]:

    violations = []

    if tests["passed"] < MIN_TEST_COUNT:

        violations.append(
            f"Expected at least {MIN_TEST_COUNT} "
            f"passing tests, got {tests['passed']}."
        )

    if tests["failed"] > 0:

        violations.append(
            f"{tests['failed']} tests failed."
        )

    if tests["errors"] > 0:

        violations.append(
            f"{tests['errors']} test errors occurred."
        )

    if tests["skipped"] > 0:

        violations.append(
            f"{tests['skipped']} tests were skipped."
        )

    thresholds = (
        (
            "statement_coverage",
            MIN_STATEMENT_COVERAGE,
        ),
        (
            "branch_coverage",
            MIN_BRANCH_COVERAGE,
        ),
        (
            "overall_coverage",
            MIN_OVERALL_COVERAGE,
        ),
    )

    for metric, minimum in thresholds:

        actual = coverage[metric]

        if actual < minimum:

            violations.append(
                f"{metric}: {actual:.2f}% "
                f"is below {minimum:.2f}%."
            )

    return violations


def print_test_summary(
    tests: dict,
) -> None:

    print_section(
        "DISTRIBUTED TASK QUEUE - TEST SUMMARY"
    )

    print(
        f"Total tests : {tests['total']}"
    )

    print(
        f"Passed      : {tests['passed']}"
    )

    print(
        f"Failed      : {tests['failed']}"
    )

    print(
        f"Errors      : {tests['errors']}"
    )

    print(
        f"Skipped     : {tests['skipped']}"
    )


def print_coverage_summary(
    coverage: dict,
) -> None:

    print_section(
        "DISTRIBUTED TASK QUEUE - COVERAGE SUMMARY"
    )

    print(
        "Total statements   : "
        f"{coverage['total_statements']}"
    )

    print(
        "Covered statements : "
        f"{coverage['covered_statements']}"
    )

    print(
        "Statement coverage : "
        f"{coverage['statement_coverage']:.2f}%"
    )

    print()

    print(
        "Total branches     : "
        f"{coverage['total_branches']}"
    )

    print(
        "Covered branches   : "
        f"{coverage['covered_branches']}"
    )

    print(
        "Branch coverage    : "
        f"{coverage['branch_coverage']:.2f}%"
    )

    print()

    print(
        "Overall coverage   : "
        f"{coverage['overall_coverage']:.2f}%"
    )


def save_validation_summary(
    report_directory: Path,
    tests: dict,
    coverage: dict,
    violations: list[str],
) -> None:

    summary = {
        "generated_at": datetime.now(
            UTC
        ).isoformat(),

        "tests": tests,

        "coverage": coverage,

        "quality_gates": {
            "minimum_test_count": MIN_TEST_COUNT,
            "minimum_statement_coverage": (
                MIN_STATEMENT_COVERAGE
            ),
            "minimum_branch_coverage": (
                MIN_BRANCH_COVERAGE
            ),
            "minimum_overall_coverage": (
                MIN_OVERALL_COVERAGE
            ),
        },

        "violations": violations,

        "status": (
            "FAILED"
            if violations
            else "PASSED"
        ),
    }

    output_path = (
        report_directory
        / "summary.json"
    )

    with output_path.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            summary,
            file,
            indent=4,
        )


def main() -> int:

    print_section(
        "DISTRIBUTED TASK QUEUE - PROJECT VALIDATION"
    )

    if run_dependency_check() != 0:

        print(
            "Dependency validation failed."
        )

        return 1

    report_directory = create_report_directory()

    test_exit_code = run_regression_tests(
        report_directory
    )

    if test_exit_code != 0:

        print(
            "\nRegression testing failed."
        )

        print(
            f"Available reports: {report_directory}"
        )

        return test_exit_code

    try:

        tests = load_test_summary(
            report_directory
        )

        coverage = load_coverage_summary(
            report_directory
        )

    except (
        OSError,
        ValueError,
        KeyError,
        ElementTree.ParseError,
    ) as error:

        print(
            f"Unable to load validation reports: {error}"
        )

        return 1

    violations = evaluate_quality_gates(
        tests,
        coverage,
    )

    print_test_summary(
        tests
    )

    print_coverage_summary(
        coverage
    )

    save_validation_summary(
        report_directory,
        tests,
        coverage,
        violations,
    )

    print_section(
        "STEP 3: QUALITY GATE RESULTS"
    )

    print(
        f"Reports directory: {report_directory}"
    )

    if violations:

        for violation in violations:

            print(
                f"[FAIL] {violation}"
            )

        print(
            "\nPROJECT VALIDATION FAILED"
        )

        return 1

    print(
        "[PASS] Dependency consistency"
    )

    print(
        "[PASS] Regression tests"
    )

    print(
        "[PASS] Minimum test count"
    )

    print(
        "[PASS] Statement coverage"
    )

    print(
        "[PASS] Branch coverage"
    )

    print(
        "[PASS] Overall coverage"
    )

    print(
        "\nPROJECT VALIDATION PASSED"
    )

    return 0


if __name__ == "__main__":

    sys.exit(
        main()
    )
