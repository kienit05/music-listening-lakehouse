import pytest

from scripts.run_batch import build_steps, select_steps

DATE = "2026-11-25"


def names(steps):
    return [name for name, _ in steps]


def test_date_is_passed_to_batch_steps_only():
    steps = dict(build_steps(DATE))
    for name in ("download", "bronze", "silver"):
        assert DATE in steps[name]
    assert DATE not in steps["fact"]   # fact luôn dựng lại mọi batch vì khoá dim đổi theo dữ liệu
    assert DATE not in steps["marts"]


def test_dependency_order():
    n = names(build_steps(DATE))
    for earlier, later in [("bronze", "silver"), ("silver", "dim_artist"),
                           ("dim_artist", "dim_track"), ("dim_track", "fact"),
                           ("dim_release", "fact"), ("fact", "marts"),
                           ("marts", "integrity"), ("integrity", "export"),
                           ("export", "local_counts")]:
        assert n.index(earlier) < n.index(later)


def test_from_keeps_the_tail():
    steps = select_steps(build_steps(DATE), start="fact")
    assert names(steps)[0] == "fact"
    assert names(steps)[-1] == "local_counts"


def test_only_and_unknown_step():
    assert names(select_steps(build_steps(DATE), only="marts")) == ["marts"]
    with pytest.raises(SystemExit):
        select_steps(build_steps(DATE), start="khong_co")

def test_step_names_are_unique():
    n = names(build_steps(DATE))
    assert len(n) == len(set(n))