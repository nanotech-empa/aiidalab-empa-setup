"""Acquisition through personal or site entitlement, without proprietary bytes."""

import hashlib
from unittest.mock import Mock

import pytest

from empa_setup_utils import orca_download as download


def reply(content, *, media="text/html", location=None):
    response = Mock()
    response.headers = {"Content-Type": media}
    response.status_code = 200
    response.is_redirect = location is not None
    if location:
        response.headers["Location"] = location
        response.status_code = 302
    response.iter_content.return_value = [content]
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    return response


@pytest.fixture
def acquisition(monkeypatch, tmp_path):
    monkeypatch.setattr(download.Path, "home", lambda: tmp_path)
    monkeypatch.setattr(download, "site_source", lambda: "")
    data = b"fixture licensed bytes"
    variables = {
        "local_orca_archive_name": "orca_6_1_1_linux_x86-64_shared_openmpi418.tar.xz",
        "local_orca_archive_sha256": hashlib.sha256(data).hexdigest(),
    }
    session = Mock()
    session.__enter__ = Mock(return_value=session)
    session.__exit__ = Mock(return_value=False)
    monkeypatch.setattr(download.requests, "Session", lambda: session)
    return variables, data, session


def test_user_signs_in_once_then_apply_downloads_checks_and_reuses(acquisition):
    variables, data, session = acquisition
    session.get.side_effect = [
        reply(
            b'<form method="post"><input type="password" name="password"><input type="hidden" name="t" value="csrf"></form>'
        ),
        reply(b'<a href="/filebase/">Downloads</a>'),
        reply(
            b'<nav class="pagination"><a rel="next" href="/filebase/?page=2">Next</a></nav>'
        ),
        reply(
            b'<a href="/filebase/file/42/">ORCA 6.1.1, Linux, x86-64, .tar.xz Archive</a>'
            b'<a href="/filebase/file/43/">ORCA 6.1.1, Linux, x86-64, Installer Version</a>'
            b'<a href="/filebase/file/44/">ORCA 6.1.1, Linux, x86-64, AVX2 .tar.xz Archive</a>'
        ),
        reply(b'<a href="/filebase/file-download/42/">Download</a>'),
        reply(data, media="application/octet-stream"),
    ]
    session.post.return_value = reply(b"", location="/")
    path = download.download_archive(variables, "user", "secret")
    assert path.read_bytes() == data and path.stat().st_mode & 0o777 == 0o600
    args, kwargs = session.post.call_args
    assert args == (download.LOGIN,)
    assert kwargs["data"] == {"username": "user", "password": "secret", "t": "csrf"}
    assert kwargs["allow_redirects"] is False
    assert download.download_archive(variables) == path
    assert session.post.call_count == 1 and session.get.call_count == 6
    assert session.get.call_args_list[4].args[0].endswith("/file/42/")


def test_wrong_download_leaves_no_archive_or_partial_file(acquisition, monkeypatch):
    variables, _, session = acquisition
    monkeypatch.setattr(
        download, "site_source", lambda: "https://licensed.example.test/orca"
    )
    session.get.return_value = reply(b"wrong bytes", media="application/octet-stream")
    with pytest.raises(download.DownloadError, match="checksum"):
        download.download_archive(variables)
    target = download.cache_path(variables)
    assert list(target.parent.iterdir()) == []
    session.post.assert_not_called()


def test_forum_password_can_only_be_posted_to_its_own_login(acquisition):
    variables, _, session = acquisition
    session.get.return_value = reply(
        b'<form action="https://elsewhere.example/login"><input type="password"></form>'
    )
    with pytest.raises(download.DownloadError, match="sign-in form"):
        download.download_archive(variables, "user", "secret")
    session.post.assert_not_called()


def test_forum_login_and_navigation_failures_remain_distinguishable(acquisition):
    variables, _, session = acquisition
    form = b'<form><input type="password"></form>'
    session.get.return_value = reply(form)
    session.post.return_value = reply(form)
    with pytest.raises(download.DownloadError, match="returned its sign-in form again"):
        download.download_archive(variables, "user", "secret")
    session.post.return_value = reply(b"", location="/index.php?multifactor-authentication/")
    with pytest.raises(download.DownloadError, match="interactive verification"):
        download.download_archive(variables, "user", "secret")
    session.post.return_value = reply(b"", location="/")
    session.get.side_effect = [reply(form), reply(b"<p>Welcome</p>")]
    with pytest.raises(download.DownloadError, match="did not show a Filebase link"):
        download.download_archive(variables, "user", "secret")
    refused = reply(b"")
    refused.status_code = 403
    refused.raise_for_status.side_effect = download.requests.HTTPError(
        "private-url-and-token", response=refused
    )
    session.get.side_effect = [reply(form), refused]
    with pytest.raises(download.DownloadError, match="Reading the ORCA Filebase: HTTP 403") as exc:
        download.download_archive(variables, "user", "secret")
    assert "private-url-and-token" not in str(exc.value)


def test_arm64_archive_listed_as_aarch64_after_html_sign_in(acquisition):
    variables, data, session = acquisition
    variables["local_orca_archive_name"] = variables["local_orca_archive_name"].replace("x86-64", "arm64")
    session.post.return_value = reply(b'<a href="/index.php?logout/">Log out</a>')
    session.get.side_effect = [
        reply(b'<form><input type="password"></form>'),
        reply(b'<a href="/filebase/">Filebase</a>'),
        reply(b'<a href="/filebase/file/5/">ORCA 6.1.1, Linux AArch64, .tar.xz Archive</a>'),
        reply(b'<a href="/filebase/file-download/5/">Download</a>'),
        reply(data, media="application/octet-stream"),
    ]
    stages = []
    path = download.download_archive(variables, "user", "secret", progress=stages.append)
    assert path.read_bytes() == data
    assert any("Filebase" in item for item in stages)
    assert any("SHA-256" in item for item in stages)


@pytest.mark.parametrize("cookie", ["test%2Bcookie", None])
def test_live_forum_form_requires_its_own_session_token(acquisition, cookie):
    variables, _, session = acquisition
    session.cookies = download.requests.cookies.RequestsCookieJar()
    if cookie:
        session.cookies.set("XSRF-TOKEN", cookie, domain="orcaforum.kofo.mpg.de")
    session.get.return_value = reply(
        b'<form><input type="password"><input class="xsrfTokenInput" type="hidden" '
        b'name="t" value="NOT_MODIFIED"></form>'
    )
    session.post.return_value = reply(
        b'<form><dl id="passwordContainer"><input type="password">'
        b'<small class="innerError">private message</small></dl></form>'
    )
    with pytest.raises(download.DownloadError) as error:
        download.download_archive(variables, "fixture", "fixture")
    if cookie:
        assert session.post.call_args.kwargs["data"]["t"] == "test+cookie"
        assert "marked the password field" in str(error.value)
    else:
        session.post.assert_not_called()
        assert "did not supply its sign-in cookie" in str(error.value)
    assert "private message" not in str(error.value)


@pytest.mark.parametrize("arch", ["arm64", "x86-64"])
def test_faccts_customer_login_uses_exact_archive_and_private_cache(acquisition, arch):
    variables, data, session = acquisition
    full = variables["local_orca_archive_name"].replace("x86-64", arch)
    nodmrg = full.replace(".tar.xz", "_nodmrg.tar.xz")
    filename, other = (nodmrg, full) if arch == "x86-64" else (full, nodmrg)
    variables["local_orca_archive_name"] = filename
    listing = (f'<a href="/customer/other">{other}</a>'
               f'<a href="/customer/archive">{filename}</a>').encode()
    session.get.side_effect = [
        reply(b"", location="/customer/login?came_from=%2Fcustomer"),
        reply(b'<form method="POST"><input name="username"><input name="password" type="password">'
              b'<input type="hidden" name="came_from" value="/customer"></form>'),
        reply(listing),
        reply(b"", location="https://distribution.example.test/file"),
    ]
    session.post.return_value = reply(b"", location="/customer")
    session.send.return_value = reply(data, media="application/x-xz")
    path = download.download_archive(variables, "fixture", "fixture", provider="faccts")
    assert path.read_bytes() == data
    assert session.post.call_args.args == (download.FACCTS_LOGIN + "?came_from=%2Fcustomer",)
    assert session.post.call_args.kwargs["allow_redirects"] is False
    assert session.post.call_args.kwargs["data"] == dict(username="fixture", password="fixture", came_from="/customer")
    assert all(call.args[0].startswith(download.FACCTS + "/") for call in session.get.call_args_list)
    assert session.get.call_args.args == (download.FACCTS + "/customer/archive",)
    storage_request = session.send.call_args.args[0]
    assert storage_request.method == "GET" and not storage_request.headers and storage_request.body is None
    assert download.download_archive(variables, provider="faccts") == path
    assert session.post.call_count == 1


def test_faccts_refuses_unexpected_form_and_reports_missing_build(acquisition):
    variables, _, session = acquisition
    session.get.side_effect = [
        reply(b"", location="/customer/login"),
        reply(b'<form method="POST" action="https://other.example/login"><input name="username"><input name="password" type="password"></form>'),
    ]
    with pytest.raises(download.DownloadError, match="customer sign-in form has changed"):
        download.download_archive(variables, "fixture", "fixture", provider="faccts")
    session.post.assert_not_called()
    session.get.side_effect = [
        reply(b"", location="/customer/login"),
        reply(b'<form method="POST"><input name="username"><input type="password" name="password"></form>'),
    ]
    session.post.return_value = reply(b'<a href="/customer/other">orca_6_1_1_linux_x86-64_shared_openmpi418_nodmrg.tar.xz</a>')
    with pytest.raises(download.DownloadError, match="did not list the selected archive"):
        download.download_archive(variables, "fixture", "fixture", provider="faccts")
    session.send.assert_not_called()
