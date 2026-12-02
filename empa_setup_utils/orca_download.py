"""Acquire the selected ORCA archive in the user's own licensed session."""

import hashlib
import os
import re
import tempfile
from collections import deque
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

FORUM = "https://orcaforum.kofo.mpg.de"
LOGIN = FORUM + "/index.php?login/"
REGISTER = FORUM + "/index.php?register/"


class DownloadError(ValueError):
    """A diagnostic suitable for display, without personal URLs or credentials."""


def cache_path(variables):
    name = variables["local_orca_archive_name"]
    digest = variables["local_orca_archive_sha256"]
    if Path(name).name != name or not re.fullmatch(r"[\w.-]+\.tar\.xz", name):
        raise DownloadError("Invalid ORCA archive name in the catalog.")
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise DownloadError("Invalid ORCA archive checksum in the catalog.")
    return Path.home() / ".cache" / "empa-setup" / "orca" / digest / name


def site_source():
    """An administrator may configure a distribution channel covered by the site licence."""
    import platform

    return os.environ.get(f"EMPA_ORCA_ARCHIVE_URL_{platform.machine().upper()}", "")


def _forum_url(base, href):
    url = urljoin(base, href)
    return url if urlsplit(url)[:2] == ("https", "orcaforum.kofo.mpg.de") else None


def _forum_get(session, url):
    for _ in range(6):
        response = session.get(
            url, stream=True, timeout=(10, 60), allow_redirects=False
        )
        if not response.is_redirect:
            response.raise_for_status()
            return response
        url = _forum_url(url, response.headers["Location"])
        response.close()
        if not url:
            break
    raise DownloadError(
        "The ORCA Forum redirected outside the supported download channel."
    )


def _document(response):
    with response:
        # Read only HTML navigation pages, never load the vendor archive into memory.
        page = bytearray()
        for chunk in response.iter_content(65536):
            page.extend(chunk)
            if len(page) > 2 * 1024 * 1024:
                raise DownloadError("Unexpected document in the ORCA download area.")
    return BeautifulSoup(bytes(page), "html.parser")


def _forum_archive(session, username, password, filename):
    login = _document(_forum_get(session, LOGIN))
    form = login.select_one("form:has(input[type=password])")
    if form is None or _forum_url(LOGIN, form.get("action", "")) != LOGIN:
        raise DownloadError("The official ORCA Forum sign-in form has changed.")
    fields = {
        el["name"]: el.get("value", "")
        for el in form.select("input[type=hidden][name]")
    }
    fields.update(username=username, password=password)
    with session.post(
        LOGIN, data=fields, allow_redirects=False, timeout=(10, 60)
    ) as reply:
        if reply.status_code not in (302, 303):
            raise DownloadError(
                "Sign in to the ORCA Forum to check your account, licence or any required verification, then retry."
            )
        home = _forum_url(LOGIN, reply.headers.get("Location", ""))
    if not home:
        raise DownloadError("The official ORCA Forum needs an interactive sign-in.")
    # Follow the download navigation offered to this signed-in user. Select the
    # pinned release and plain shared archive, never another version or build.
    pages = deque([(home, False)])
    seen = set()
    release = re.match(r"orca_(\d+)_(\d+)_(\d+)_linux_([^_]+)_", filename)
    if not release:
        raise DownloadError("Unrecognized ORCA release filename in the catalog.")
    version = ".".join(release.groups()[:3])
    architecture = release[4].lower()
    while pages and len(seen) < 24:
        url, matched_file = pages.popleft()
        if url in seen:
            continue
        seen.add(url)
        response = _forum_get(session, url)
        media = response.headers.get("Content-Type", "").lower()
        if "html" not in media:
            if matched_file:
                return response
            response.close()
            continue
        doc = _document(response)
        for link in doc.select("a[href]"):
            href = _forum_url(url, link["href"])
            if not href or href in seen:
                continue
            label = " ".join(link.stripped_strings)
            detail = unquote(
                " ".join((href, label, link.get("title", ""), link.get("download", "")))
            ).lower()
            exact = filename.lower() in detail
            build = (
                re.search(r"\borca\s+" + re.escape(version) + r"\b", label, re.I)
                and "linux" in detail
                and architecture in detail
                and "tar.xz" in detail
                and not any(
                    x in detail for x in ("avx2", "nodmrg", "no-dmrg", "installer")
                )
            )
            if (
                exact
                or build
                or (
                    matched_file
                    and ("download" in label.lower() or "file-download" in href)
                )
            ):
                pages.appendleft((href, True))
            elif (
                not matched_file
                and "filebase" in href.lower()
                and (
                    "next" in link.get("rel", [])
                    or link.find_parent(class_="pagination")
                )
            ):
                pages.append((href, False))
            elif "filebase" in href.lower() and (
                label.lower()
                in (
                    "downloads",
                    "download",
                    "filebase",
                    "orca",
                    "orca downloads",
                    "linux",
                )
                or re.search(r"\borca\s+6(?:\.1(?:\.1)?)?\s*$", label, re.I)
            ):
                pages.append((href, False))
    raise DownloadError(
        "Your ORCA Forum session did not offer the catalogued archive. Check your download entitlement or ask your site administrator to configure an authorized download source."
    )


def download_archive(variables, username="", password=""):
    """Download on Apply and publish a private file only after its SHA-256 matches."""
    target = cache_path(variables)
    expected = variables["local_orca_archive_sha256"]
    if target.is_file():
        with target.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() == expected:
                return target
    source = site_source()
    if not source and not (username and password):
        raise DownloadError(
            "Enter your registered ORCA Forum account to download ORCA."
        )
    try:
        with requests.Session() as session:
            if source:
                if urlsplit(source).scheme != "https":
                    raise DownloadError(
                        "The configured ORCA distribution source must use HTTPS."
                    )
                response = session.get(
                    source, timeout=(10, 120), stream=True, allow_redirects=False
                )
                if response.is_redirect:
                    response.close()
                    raise DownloadError(
                        "The configured source must point to the authorized HTTPS archive."
                    )
                response.raise_for_status()
            else:
                response = _forum_archive(session, username, password, target.name)
            with response:
                if "html" in response.headers.get("Content-Type", "").lower():
                    raise DownloadError(
                        "The download source returned a sign-in page instead of the ORCA archive."
                    )
                target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                with tempfile.NamedTemporaryFile(
                    dir=target.parent, delete=False
                ) as output:
                    temp = Path(output.name)
                    try:
                        digest = hashlib.sha256()
                        for chunk in response.iter_content(1024 * 1024):
                            digest.update(chunk)
                            output.write(chunk)
                        if digest.hexdigest() != expected:
                            raise DownloadError(
                                "The downloaded ORCA archive differs from the selected release checksum."
                            )
                        output.flush()
                        os.replace(temp, target)
                    finally:
                        temp.unlink(missing_ok=True)
    except requests.RequestException:
        raise DownloadError(
            "The authorized ORCA download failed. Check the connection or access and retry."
        ) from None
    return target
