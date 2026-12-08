"""
Tests of the account blacklist of download_list_product_multithread_v4:

- a product absent from the S3 bucket (NotFound) or a local disk problem
  (MoveError) must not blacklist the account used to download it;
- only consecutive account errors (AuthError, S3Error) blacklist an account;
- when every account of the group is blacklisted the download loop stops.
"""

import os
import threading
from collections import defaultdict
from concurrent.futures import Future
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from cdsodatacli.download import (
    download_list_product_multithread_v4,
    process_completed_futures,
)
from cdsodatacli.session import MAX_SESSION_PER_ACCOUNT

LOGIN = "user1@example.fr"
FAKE_CONF = {
    "pre_spool": "/fake/pre_spool",
    "s3_bucket": "eodata",
    "logins": {
        "user1@example.fr": {"s3-access-key": "K1", "s3-secret": "S1"},
        "user2@example.fr": {"s3-access-key": "K2", "s3-secret": "S2"},
    },
}


def _done_future(safename, status, login=LOGIN, session_id=0):
    fut = Future()
    fut.set_result((np.nan, 1.0, 0.0, status, safename))
    return fut, {"safename": safename, "login": login, "s3_session_id": session_id}


def _process(statuses, errors_per_account=None, blacklist=None):
    """Run process_completed_futures on one future per status, same login."""
    safenames = [f"SAFE_{i}" for i in range(len(statuses))]
    df2 = pd.DataFrame({"safe": safenames, "status": [2] * len(safenames)})
    done, future_to_info = set(), {}
    for ii, (safe, status) in enumerate(zip(safenames, statuses)):
        fut, info = _done_future(safe, status, session_id=ii % MAX_SESSION_PER_ACCOUNT)
        done.add(fut)
        future_to_info[fut] = info
    sessions = {LOGIN: {i: True for i in range(MAX_SESSION_PER_ACCOUNT)}}
    errors_per_account = (
        defaultdict(int) if errors_per_account is None else errors_per_account
    )
    blacklist = [] if blacklist is None else blacklist
    out = process_completed_futures(
        done,
        future_to_info,
        df2,
        MagicMock(),
        [],
        [],
        [],
        [],
        [],
        defaultdict(int),
        errors_per_account,
        blacklist,
        sessions,
    )
    return out[2], out[10], out[11]


class TestProcessCompletedFuturesBlacklist:
    @pytest.mark.parametrize("status", ["NotFound", "MoveError"])
    def test_product_errors_do_not_blacklist(self, status):
        df2, errors, blacklist = _process([status] * (MAX_SESSION_PER_ACCOUNT + 2))
        assert blacklist == []
        assert errors[LOGIN] == 0
        assert (df2["status"] == -1).all()

    @pytest.mark.parametrize("status", ["AuthError", "S3Error"])
    def test_account_errors_blacklist(self, status):
        _, errors, blacklist = _process([status] * MAX_SESSION_PER_ACCOUNT)
        assert blacklist == [LOGIN]
        assert errors[LOGIN] == MAX_SESSION_PER_ACCOUNT

    def test_blacklist_has_no_duplicate(self):
        errors = defaultdict(int)
        blacklist = []
        _process(["AuthError"] * MAX_SESSION_PER_ACCOUNT, errors, blacklist)
        _process(["AuthError"] * MAX_SESSION_PER_ACCOUNT, errors, blacklist)
        assert blacklist == [LOGIN]

    def test_success_resets_account_error_count(self):
        errors = defaultdict(int)
        blacklist = []
        _process(["S3Error"] * (MAX_SESSION_PER_ACCOUNT - 1), errors, blacklist)
        _process(["Downloaded"], errors, blacklist)
        _process(["S3Error"] * (MAX_SESSION_PER_ACCOUNT - 1), errors, blacklist)
        assert blacklist == []
        assert errors[LOGIN] == MAX_SESSION_PER_ACCOUNT - 1

    def test_errors_accumulate_across_calls(self):
        errors = defaultdict(int)
        blacklist = []
        for _ in range(MAX_SESSION_PER_ACCOUNT):
            _process(["AuthError"], errors, blacklist)
        assert blacklist == [LOGIN]


@pytest.fixture
def v4_env():
    """Real v4 loop and session handling, fake conf and no disk access."""

    def _filter(cpt, df, outputdir, force_download, cdsodatacli_conf, extension=""):
        result = df.copy()
        result["outputpath"] = [f"/fake/spool/{s}" for s in result["safe"]]
        return result, cpt

    with (
        patch("cdsodatacli.download.get_conf", return_value=FAKE_CONF),
        patch("cdsodatacli.download.tqdm", side_effect=lambda *a, **kw: MagicMock()),
        patch(
            "cdsodatacli.download.filter_product_already_present",
            side_effect=_filter,
        ),
    ):
        yield


def _run_v4(worker, n_products, timeout=60):
    safenames = [f"SAFE_{i:02d}" for i in range(n_products)]
    inputdf = pd.DataFrame(
        {
            "safename": safenames,
            "S3Path": [f"Sentinel-1/SAR/GRD/{s}.SAFE" for s in safenames],
        }
    )
    result = {}

    def target():
        with patch(
            "cdsodatacli.download.cds_s3_download_one_product", side_effect=worker
        ):
            result["df"] = download_list_product_multithread_v4(
                inputdf, "/fake/out", account_group="logins"
            )

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    assert not thread.is_alive(), "download loop did not terminate"
    return result["df"]


class TestV4Blacklist:
    def test_all_notfound_tries_every_product(self, v4_env):
        """Listing of non-existent products (e.g. wrong hash): every product is
        tried, no account blacklisted, so no product is skipped."""
        calls = []
        lock = threading.Lock()

        def worker(s3_path, s3_credentials, output_path, conf):
            with lock:
                calls.append(output_path)
            return np.nan, 0.1, 0.0, "NotFound", os.path.basename(output_path)

        df = _run_v4(worker, n_products=20)
        assert len(calls) == 20
        assert (df["status"] == -1).all()

    def test_loop_stops_when_all_accounts_blacklisted(self, v4_env):
        """Refused credentials on every account: loop ends, products in error."""
        calls = []
        lock = threading.Lock()

        def worker(s3_path, s3_credentials, output_path, conf):
            with lock:
                calls.append(output_path)
            return np.nan, 0.1, 0.0, "AuthError", os.path.basename(output_path)

        df = _run_v4(worker, n_products=40)
        assert (df["status"] == -1).all()
        # at most one more round of sessions after the blacklist is reached
        assert len(calls) < 40
