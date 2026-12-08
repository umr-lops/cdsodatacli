"""
Check, one by one, the CDSE accounts declared in a cdsodatacli configuration file.

For each account two independent checks are done:

- ``password``: request an access token to the CDSE identity server
  (``URL_identity``) with the login and its ``cdse-psswd``;
- ``s3``: list one object of the S3 bucket (``s3_bucket`` on ``s3_endpoint``)
  with the ``s3-access-key`` / ``s3-secret`` of the account.

Each check gives ``OK``, ``INVALID`` (credentials refused: obsolete password,
deleted account, revoked S3 keys...), ``ERROR`` (network, rate limit... the
credentials could not be tested) or ``MISSING`` (no such credential in the
configuration file).

Secrets are never printed.

Usage::

    check-cdse-logins --config-file localconfig.yml [--group groupS1Cyclones]
"""

import argparse
import logging
import sys
import time

import boto3
import requests
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from cdsodatacli.download import S3_AUTH_ERROR_CODES
from cdsodatacli.utils import get_conf

logger = logging.getLogger(__name__)

OK = "OK"
INVALID = "INVALID"
ERROR = "ERROR"
MISSING = "MISSING"
CREDENTIAL_KEYS = ("cdse-psswd", "s3-access-key", "s3-secret")


def _iter_group_items(value):
    """Yield (login, credentials) pairs of an account group, whatever its layout.

    A group is either a dict ``{login: credentials}`` or a list of one-key
    dicts ``[{login: credentials}, ...]``. ``credentials`` is either a dict
    (see CREDENTIAL_KEYS) or a plain password string (``default_login``).
    Anything else yields nothing.
    """
    if isinstance(value, dict):
        items = value.items()
    elif isinstance(value, list):
        items = [
            (login, creds)
            for elem in value
            if isinstance(elem, dict) and len(elem) == 1
            for login, creds in elem.items()
        ]
    else:
        return
    for login, creds in items:
        if not isinstance(login, str) or "@" not in login:
            continue
        if isinstance(creds, str):
            yield login, {"cdse-psswd": creds}
        elif isinstance(creds, dict) and any(k in creds for k in CREDENTIAL_KEYS):
            yield login, creds


def collect_accounts(conf, groups=None):
    """List the distinct accounts of a cdsodatacli configuration.

    Parameters
    ----------
    conf (dict): cdsodatacli configuration
    groups (list of str): restrict to these account groups [optional, default all]

    Returns
    -------
    accounts (list of dict): with keys 'login', 'groups' (list of str) and
        'credentials' (dict). A login appearing in several groups with the same
        credentials (or a subset of them, e.g. a password-only entry of
        ``default_login``) is listed once; with different credentials, once per
        set.

    Examples
    --------
    >>> conf = {
    ...     "logins": {"a@x.fr": {"cdse-psswd": "p", "s3-access-key": "k"}},
    ...     "grp": [{"a@x.fr": {"cdse-psswd": "p", "s3-access-key": "k"}}],
    ...     "default_login": {"b@x.fr": "p2", "a@x.fr": "p"},
    ...     "spools": {"default": "./spool"},
    ... }
    >>> [(a["login"], a["groups"]) for a in collect_accounts(conf)]
    [('a@x.fr', ['logins', 'grp', 'default_login']), ('b@x.fr', ['default_login'])]
    """
    if groups is not None:
        unknown = [g for g in groups if g not in conf]
        if unknown:
            raise ValueError(f"account group(s) not in configuration: {unknown}")
    accounts = {}
    for group, value in conf.items():
        if groups is not None and group not in groups:
            continue
        for login, creds in _iter_group_items(value):
            key = (login,) + tuple(str(creds.get(k)) for k in CREDENTIAL_KEYS)
            if key not in accounts:
                accounts[key] = {"login": login, "groups": [], "credentials": creds}
            accounts[key]["groups"].append(group)
    accounts = list(accounts.values())
    # fold an entry into another one of the same login when its credentials are
    # a subset of the other's (e.g. default_login password-only entry)
    merged = []
    for acc in accounts:
        target = next(
            (
                other
                for other in accounts
                if other is not acc
                and other["login"] == acc["login"]
                and _is_subset(acc["credentials"], other["credentials"])
                and not _is_subset(other["credentials"], acc["credentials"])
            ),
            None,
        )
        if target is None:
            merged.append(acc)
        else:
            target["groups"].extend(
                g for g in acc["groups"] if g not in target["groups"]
            )
    return merged


def _is_subset(creds, other):
    """True if every credential defined in ``creds`` has the same value in ``other``."""
    return all(
        other.get(k) == creds[k] for k in CREDENTIAL_KEYS if creds.get(k) is not None
    )


def check_password(conf, login, password, timeout=20):
    """Request a CDSE access token for ``login``.

    Returns
    -------
    status (str): OK, INVALID, ERROR or MISSING
    detail (str): reason given by the identity server (never the password)
    """
    if not password:
        return MISSING, "no cdse-psswd"
    try:
        response = requests.post(
            conf["URL_identity"],
            data={
                "client_id": "cdse-public",
                "username": login,
                "password": password,
                "grant_type": "password",
            },
            timeout=timeout,
        )
    except requests.RequestException as e:
        return ERROR, f"{type(e).__name__}: {e}"
    if response.status_code == 200 and response.json().get("access_token"):
        return OK, ""
    try:
        body = response.json()
        detail = body.get("error_description") or body.get("error") or ""
    except ValueError:
        detail = response.text[:200]
    detail = f"HTTP {response.status_code} {detail}".strip()
    # 401 / invalid_grant: wrong password, disabled or deleted account
    if response.status_code == 401 or "invalid_grant" in response.text:
        return INVALID, detail
    return ERROR, detail


def check_s3_keys(conf, access_key, secret, timeout=20):
    """List one object of the CDSE S3 bucket with the given S3 keys.

    Returns
    -------
    status (str): OK, INVALID, ERROR or MISSING
    detail (str): S3 error code and message (never the secret)
    """
    if not access_key or not secret:
        return MISSING, "no s3-access-key/s3-secret"
    client = boto3.client(
        "s3",
        endpoint_url=conf.get("s3_endpoint", "https://eodata.dataspace.copernicus.eu"),
        aws_access_key_id=access_key,
        aws_secret_access_key=secret,
        region_name=conf.get("s3_region", "default"),
        config=Config(
            connect_timeout=timeout, read_timeout=timeout, retries={"max_attempts": 1}
        ),
    )
    try:
        client.list_objects_v2(
            Bucket=conf.get("s3_bucket", "eodata"), Prefix="Sentinel-1/", MaxKeys=1
        )
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code", ""))
        message = e.response.get("Error", {}).get("Message", "")
        detail = f"{code} {message}".strip()
        if code in S3_AUTH_ERROR_CODES:
            return INVALID, detail
        return ERROR, detail
    except BotoCoreError as e:
        return ERROR, f"{type(e).__name__}: {e}"
    return OK, ""


def check_accounts(conf, accounts, do_password=True, do_s3=True, pause=1.0):
    """Run the checks on each account, sequentially.

    Parameters
    ----------
    pause (float): seconds to wait between two accounts, not to hit the
        rate limit of the CDSE identity server.

    Returns
    -------
    results (list of dict): one per account with keys 'login', 'groups',
        'password', 'password_detail', 's3', 's3_detail'
    """
    results = []
    for ii, account in enumerate(accounts):
        if ii > 0 and pause > 0:
            time.sleep(pause)
        creds = account["credentials"]
        res = {"login": account["login"], "groups": ",".join(account["groups"])}
        if do_password:
            res["password"], res["password_detail"] = check_password(
                conf, account["login"], creds.get("cdse-psswd")
            )
        else:
            res["password"], res["password_detail"] = "-", ""
        if do_s3:
            res["s3"], res["s3_detail"] = check_s3_keys(
                conf, creds.get("s3-access-key"), creds.get("s3-secret")
            )
        else:
            res["s3"], res["s3_detail"] = "-", ""
        logger.info("%s: password=%s s3=%s", res["login"], res["password"], res["s3"])
        results.append(res)
    return results


def format_report(results):
    """Format the results as a plain text table, one line per account."""
    headers = ("login", "password", "s3", "groups", "details")
    rows = []
    for r in results:
        details = "; ".join(
            f"{name}: {r[name + '_detail']}"
            for name in ("password", "s3")
            if r[name + "_detail"]
        )
        rows.append((r["login"], r["password"], r["s3"], r["groups"], details))
    widths = [
        max([len(h)] + [len(row[i]) for row in rows]) for i, h in enumerate(headers)
    ]
    widths[-1] = 0  # no padding on the last column
    lines = ["  ".join(h.ljust(w) for h, w in zip(headers, widths)).rstrip()]
    for row in rows:
        lines.append("  ".join(c.ljust(w) for c, w in zip(row, widths)).rstrip())
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Check one by one the CDSE accounts (password and S3 keys) "
        "of a cdsodatacli configuration file, to find obsolete ones."
    )
    parser.add_argument(
        "--config-file",
        default=None,
        help="cdsodatacli configuration file [default: localconfig.yml or config.yml]",
    )
    parser.add_argument(
        "--group",
        action="append",
        default=None,
        help="account group to check (repeatable) [default: all groups]",
    )
    parser.add_argument(
        "--skip-password", action="store_true", help="do not check the passwords"
    )
    parser.add_argument("--skip-s3", action="store_true", help="do not check S3 keys")
    parser.add_argument(
        "--pause",
        type=float,
        default=1.0,
        help="seconds between two accounts [default: 1]",
    )
    parser.add_argument("--verbose", action="store_true", help="debug logs")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    conf = get_conf(path_config_file=args.config_file)
    accounts = collect_accounts(conf, groups=args.group)
    if not accounts:
        print("no account found in the configuration file")
        return 1
    results = check_accounts(
        conf,
        accounts,
        do_password=not args.skip_password,
        do_s3=not args.skip_s3,
        pause=args.pause,
    )
    print(format_report(results))
    n_bad = sum(1 for r in results if INVALID in (r["password"], r["s3"]))
    n_err = sum(1 for r in results if ERROR in (r["password"], r["s3"]))
    print(
        f"\n{len(results)} account(s) checked: {n_bad} with refused credentials, "
        f"{n_err} not testable (ERROR)"
    )
    return 1 if n_bad or n_err else 0


def entrypoint():
    sys.exit(main())


if __name__ == "__main__":
    entrypoint()
