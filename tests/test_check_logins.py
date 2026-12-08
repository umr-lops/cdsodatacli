"""Tests of the check-cdse-logins script (no network: requests/boto3 mocked)."""

from unittest.mock import MagicMock, patch

import pytest
import requests
from botocore.exceptions import ClientError, EndpointConnectionError

from cdsodatacli.scripts import check_logins
from cdsodatacli.scripts.check_logins import (
    ERROR,
    INVALID,
    MISSING,
    OK,
    check_accounts,
    check_password,
    check_s3_keys,
    collect_accounts,
    format_report,
    main,
)

CONF = {
    "URL_identity": "https://identity.fake/token",
    "s3_endpoint": "https://eodata.fake",
    "s3_bucket": "eodata",
    "default_login": {"solo@x.fr": "pwd0", "b@x.fr": "pb"},
    "logins": {
        "a@x.fr": {"cdse-psswd": "pa", "s3-access-key": "ka", "s3-secret": "sa"},
        "b@x.fr": {"cdse-psswd": "pb", "s3-access-key": "kb", "s3-secret": "sb"},
    },
    "groupS1Cyclones": [
        {"a@x.fr": {"cdse-psswd": "pa", "s3-access-key": "ka", "s3-secret": "sa"}},
        {"c@x.fr": {"cdse-psswd": "pc"}},
    ],
    "spools": {"default": "./spool"},
    "archives": {"default": "./archive"},
    "list_sar_unit_private_data": ["S1E", "S1F"],
}


def _response(status_code, payload):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = payload
    resp.text = str(payload)
    return resp


class TestCollectAccounts:
    def test_all_groups(self):
        accounts = collect_accounts(CONF)
        assert [a["login"] for a in accounts] == [
            "solo@x.fr",
            "a@x.fr",
            "b@x.fr",
            "c@x.fr",
        ]
        a = next(acc for acc in accounts if acc["login"] == "a@x.fr")
        assert a["groups"] == ["logins", "groupS1Cyclones"]

    def test_password_only_group(self):
        accounts = collect_accounts(CONF, groups=["default_login"])
        assert accounts[0]["credentials"] == {"cdse-psswd": "pwd0"}

    def test_restrict_to_group(self):
        accounts = collect_accounts(CONF, groups=["groupS1Cyclones"])
        assert [a["login"] for a in accounts] == ["a@x.fr", "c@x.fr"]

    def test_unknown_group_raises(self):
        with pytest.raises(ValueError):
            collect_accounts(CONF, groups=["nope"])

    def test_password_only_entry_merged(self):
        b = next(acc for acc in collect_accounts(CONF) if acc["login"] == "b@x.fr")
        assert b["groups"] == ["logins", "default_login"]
        assert b["credentials"]["s3-access-key"] == "kb"

    def test_same_login_different_credentials_listed_twice(self):
        conf = {
            "g1": {"a@x.fr": {"cdse-psswd": "old"}},
            "g2": {"a@x.fr": {"cdse-psswd": "new"}},
        }
        assert len(collect_accounts(conf)) == 2


class TestCheckPassword:
    def test_ok(self):
        with patch.object(
            check_logins.requests,
            "post",
            return_value=_response(200, {"access_token": "tok"}),
        ):
            assert check_password(CONF, "a@x.fr", "pa") == (OK, "")

    @pytest.mark.parametrize("http_code", [400, 401])
    def test_invalid(self, http_code):
        payload = {
            "error": "invalid_grant",
            "error_description": "Invalid user credentials",
        }
        with patch.object(
            check_logins.requests, "post", return_value=_response(http_code, payload)
        ):
            status, detail = check_password(CONF, "a@x.fr", "bad")
        assert status == INVALID
        assert "Invalid user credentials" in detail
        assert "bad" not in detail

    def test_server_error(self):
        with patch.object(
            check_logins.requests, "post", return_value=_response(503, {})
        ):
            assert check_password(CONF, "a@x.fr", "pa")[0] == ERROR

    def test_network_error(self):
        with patch.object(
            check_logins.requests,
            "post",
            side_effect=requests.ConnectionError("down"),
        ):
            assert check_password(CONF, "a@x.fr", "pa")[0] == ERROR

    def test_missing(self):
        assert check_password(CONF, "a@x.fr", None)[0] == MISSING


class TestCheckS3Keys:
    def test_ok(self):
        with patch.object(check_logins.boto3, "client") as client:
            client.return_value.list_objects_v2.return_value = {"KeyCount": 1}
            assert check_s3_keys(CONF, "ka", "sa") == (OK, "")
            kwargs = client.return_value.list_objects_v2.call_args.kwargs
            assert kwargs["Bucket"] == "eodata"
            assert kwargs["MaxKeys"] == 1

    @pytest.mark.parametrize(
        "code", ["InvalidAccessKeyId", "SignatureDoesNotMatch", "403"]
    )
    def test_invalid(self, code):
        with patch.object(check_logins.boto3, "client") as client:
            client.return_value.list_objects_v2.side_effect = ClientError(
                {"Error": {"Code": code, "Message": "refused"}}, "ListObjectsV2"
            )
            assert check_s3_keys(CONF, "ka", "sa")[0] == INVALID

    def test_other_client_error(self):
        with patch.object(check_logins.boto3, "client") as client:
            client.return_value.list_objects_v2.side_effect = ClientError(
                {"Error": {"Code": "SlowDown", "Message": "rate"}}, "ListObjectsV2"
            )
            assert check_s3_keys(CONF, "ka", "sa")[0] == ERROR

    def test_connection_error(self):
        with patch.object(check_logins.boto3, "client") as client:
            client.return_value.list_objects_v2.side_effect = EndpointConnectionError(
                endpoint_url="https://eodata.fake"
            )
            assert check_s3_keys(CONF, "ka", "sa")[0] == ERROR

    def test_missing(self):
        assert check_s3_keys(CONF, None, None)[0] == MISSING


class TestReportAndMain:
    def test_check_accounts_and_report(self):
        accounts = collect_accounts(CONF, groups=["groupS1Cyclones"])
        with (
            patch.object(
                check_logins, "check_password", return_value=(INVALID, "HTTP 401")
            ),
            patch.object(check_logins, "check_s3_keys", return_value=(OK, "")),
        ):
            results = check_accounts(CONF, accounts, pause=0)
        assert [r["password"] for r in results] == [INVALID, INVALID]
        report = format_report(results)
        assert "a@x.fr" in report and "c@x.fr" in report
        assert "password: HTTP 401" in report
        for secret in ("pa", "sa", "ka", "pc"):
            assert f" {secret} " not in f" {report} "

    def test_skip_checks(self):
        accounts = collect_accounts(CONF, groups=["logins"])
        results = check_accounts(
            CONF, accounts, do_password=False, do_s3=False, pause=0
        )
        assert all(r["password"] == "-" and r["s3"] == "-" for r in results)

    def test_main_exit_code(self, capsys):
        with (
            patch.object(check_logins, "get_conf", return_value=CONF),
            patch.object(check_logins, "check_password", return_value=(OK, "")),
            patch.object(check_logins, "check_s3_keys", return_value=(OK, "")),
        ):
            assert main(["--group", "logins", "--pause", "0"]) == 0
        with (
            patch.object(check_logins, "get_conf", return_value=CONF),
            patch.object(check_logins, "check_password", return_value=(OK, "")),
            patch.object(check_logins, "check_s3_keys", return_value=(INVALID, "403")),
        ):
            assert main(["--group", "logins", "--pause", "0"]) == 1
        out = capsys.readouterr().out
        assert "2 account(s) checked: 2 with refused credentials" in out
