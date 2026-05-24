from pathlib import Path


def test_expected_top_level_structure_exists() -> None:
    root = Path(__file__).resolve().parents[1]
    expected = [
        "ingestion",
        "contracts",
        "dbt_project",
        "observability",
        "orchestration",
        "serving",
        "tests",
        "pyproject.toml",
        ".gitignore",
    ]

    for relative_path in expected:
        assert (root / relative_path).exists(), relative_path


def test_dbt_project_root_has_required_files() -> None:
    root = Path(__file__).resolve().parents[1] / "dbt_project"
    assert (root / "dbt_project.yml").exists()
    assert (root / "profiles.example.yml").exists()
