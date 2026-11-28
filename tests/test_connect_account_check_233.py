"""OPEN_POINTS 2.33: _connect refuses an account the broker does not list, or a SIM/host mismatch."""
import pytest

from tradestation_nt_community.execution import check_account_identity

ACCTS = [{"AccountID": "SIM0000001F", "AccountType": "Futures", "Status": "Active"},
         {"AccountID": "11112222", "AccountType": "Futures", "Status": "Active"}]
SIM = "https://sim-api.tradestation.com/v3"
LIVE = "https://api.tradestation.com/v3"


def test_sim_account_on_sim_host_ok():
    check_account_identity(ACCTS, "SIM0000001F", SIM)


def test_live_account_on_live_host_ok():
    check_account_identity(ACCTS, "11112222", LIVE)


def test_account_not_listed_refused_without_full_id():
    with pytest.raises(RuntimeError) as e:
        check_account_identity(ACCTS, "99998888", LIVE)
    assert "...888" in str(e.value) and "99998888" not in str(e.value)


def test_sim_account_on_live_host_refused():
    with pytest.raises(RuntimeError, match="SIM prefix"):
        check_account_identity(ACCTS, "SIM0000001F", LIVE)


def test_real_account_on_sim_host_refused():
    with pytest.raises(RuntimeError, match="SIM prefix"):
        check_account_identity(ACCTS, "11112222", SIM)


def test_unknown_base_url_only_checks_membership():
    check_account_identity(ACCTS, "SIM0000001F", None)
    check_account_identity(ACCTS, "SIM0000001F", object())


@pytest.mark.parametrize("bad", [[], None, {}, "x", [{"nope": 1}], [None], [{"AccountID": ""}]])
def test_empty_or_malformed_list_is_a_failed_read_not_a_refusal(bad):
    assert check_account_identity(bad, "SIM0000001F", SIM) is False
    assert check_account_identity(bad, "11112222", SIM) is False  # even a SIM/host mismatch: nothing read


def test_well_formed_check_returns_true():
    assert check_account_identity(ACCTS, "SIM0000001F", SIM) is True
