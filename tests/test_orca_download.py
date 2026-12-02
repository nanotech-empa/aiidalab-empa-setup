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
