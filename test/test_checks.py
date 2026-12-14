import pytest

from transforms.checks import check_between, check_equal, enforce


def test_check_equal_pass_and_fail():
    assert check_equal("dup", 0, 0).ok
    assert not check_equal("dup", 3, 0).ok


def test_check_between_inclusive_bounds():
    assert check_between("rows", 63, 63, 67).ok
    assert check_between("rows", 67, 63, 67).ok
    assert not check_between("rows", 68, 63, 67).ok


def test_enforce_passes_silently_when_all_ok(capsys):
    enforce([check_equal("a", 0, 0)])
    assert "ĐẠT" in capsys.readouterr().out


def test_enforce_exits_1_when_any_fails():
    with pytest.raises(SystemExit) as exc:
        enforce([check_equal("a", 0, 0), check_equal("b", 5, 0)])
    assert exc.value.code == 1