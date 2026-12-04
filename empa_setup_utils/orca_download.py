"""Acquire the selected ORCA archive in the user's own licensed session."""

import hashlib
import json
import os
import re
import tempfile
from collections import deque
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

FORUM = "https://orcaforum.kofo.mpg.de"
LOGIN = FORUM + "/index.php?login/"
REGISTER = FORUM + "/index.php?register/"
FACCTS = "https://www.faccts.de"
FACCTS_DOWNLOADS = FACCTS + "/customer"
FACCTS_LOGIN = FACCTS_DOWNLOADS + "/login"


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


def archive_selection(variables, provider):
    """Return the catalog overrides for acquisition or reuse of an installed build."""
    if not variables.get("local_orca_faccts_archive_name"):
        return {}
    faccts = {
        "local_orca_archive_name": variables["local_orca_faccts_archive_name"],
        "local_orca_archive_sha256": variables["local_orca_faccts_archive_sha256"],
    }
    root = Path(variables["local_orca_root"])
    if (root / "orca").is_file():
        # The installer independently verifies ownership and the recorded files.
        # Select only a known catalog digest when the account provider has changed.
        try:
            receipt = json.loads((root / "empa-orca-runtime.json").read_text())
        except (OSError, ValueError):
            receipt = {}
        if isinstance(receipt, dict) and receipt.get("archive_sha256") == faccts["local_orca_archive_sha256"]:
            return faccts
        return {}
    return faccts if provider == "faccts" and not site_source() else {}


def _forum_url(base, href):
    url = urljoin(base, href)
    return url if urlsplit(url)[:2] == ("https", "orcaforum.kofo.mpg.de") else None


@contextmanager
def _network_stage(stage):
    try:
        yield
    except requests.HTTPError as error:
        code = error.response.status_code if error.response is not None else "unknown"
        raise DownloadError(f"{stage}: HTTP {code}.") from None
    except requests.RequestException:
        raise DownloadError(f"{stage}: the connection failed or timed out.") from None


def _forum_get(session, url):
    for _ in range(6):
        response = session.get(
            url, stream=True, timeout=(10, 60), allow_redirects=False
        )
        if not response.is_redirect:
            try:
                response.raise_for_status()
            except requests.HTTPError:
                response.close()
                raise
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


def _forum_archive(session, username, password, filename, progress):
    progress("Opening the ORCA Forum sign-in page…")
    with _network_stage("Opening the Forum sign-in page"):
        login = _document(_forum_get(session, LOGIN))
    form = login.select_one("form:has(input[type=password])")
    if form is None or _forum_url(LOGIN, form.get("action", "")) != LOGIN:
        raise DownloadError("The official ORCA Forum sign-in form has changed.")
    fields = {
        el["name"]: el.get("value", "")
        for el in form.select("input[type=hidden][name]")
    }
    # WoltLab fills this placeholder in the browser from the current session.
    if form.select_one('input.xsrfTokenInput[name="t"][value="NOT_MODIFIED"]'):
        token = session.cookies.get("XSRF-TOKEN")
        if not token:
            raise DownloadError("The ORCA Forum did not supply its sign-in cookie. Please retry.")
        fields["t"] = unquote(token)
    fields.update(username=username, password=password)
    progress("Signing in to the ORCA Forum…")
    with _network_stage("ORCA Forum sign-in"), session.post(
        LOGIN, data=fields, headers={"Referer": LOGIN}, allow_redirects=False, timeout=(10, 60)
    ) as reply:
        reply.raise_for_status()
        home = None
        if reply.status_code in (302, 303) and reply.headers.get("Location"):
            home = _forum_url(LOGIN, reply.headers["Location"])
        elif reply.status_code == 200:
            doc = _document(reply)
            # Some installations render the signed-in navigation directly.
            if doc.select_one('a[href*="logout" i]'):
                home = FORUM + "/"
            elif doc.select_one('form:has(input[type=password])'):
                for field, label in (("username", "username or email"), ("password", "password")):
                    if doc.select_one(f"#{field}Container .innerError, #{field}Container.formError"):
                        raise DownloadError(f"The ORCA Forum marked the {label} field. Check the account message on the Forum sign-in page.")
                raise DownloadError("The Forum returned its sign-in form again. Open the ORCA Forum to see its account message.")
        if not home or "multifactor" in home.lower():
            raise DownloadError("The Forum requires interactive verification. Open your ORCA Forum account to review it.")
    progress(f"Looking for {filename} in the Forum Filebase…")
    # Follow the download navigation offered to this signed-in user. Select the
    # pinned release and plain shared archive, never another version or build.
    pages = deque([(home, False)])
    seen = set()
    release = re.match(r"orca_(\d+)_(\d+)_(\d+)_linux_([^_]+)_", filename)
    if not release:
        raise DownloadError("Unrecognized ORCA release filename in the catalog.")
    version = ".".join(release.groups()[:3])
    architecture = release[4].lower()
    architectures = {"arm64": ("arm64", "aarch64"), "x86-64": ("x86-64", "x86_64", "amd64")}.get(architecture, (architecture,))
    saw_filebase = False
    saw_release = False
    while pages and len(seen) < 24:
        url, matched_file = pages.popleft()
        if url in seen:
            continue
        seen.add(url)
        with _network_stage("Opening the ORCA Filebase archive" if matched_file else "Reading the ORCA Filebase"):
            response = _forum_get(session, url)
        media = response.headers.get("Content-Type", "").lower()
        if "html" not in media:
            if matched_file:
                return response
            response.close()
            continue
        with _network_stage("Reading the ORCA Filebase page"):
            doc = _document(response)
        if doc.select_one('body#tpl_wcf_login, body[data-page-identifier="com.woltlab.wcf.Login"]'):
            raise DownloadError("The Filebase returned the sign-in page after the Forum login.")
        if matched_file:
            saw_release = True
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
                and any(arch in detail for arch in architectures)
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
                saw_filebase = True
                pages.append((href, False))
    if saw_release:
        raise DownloadError(f"The Forum listed {filename} but did not provide a downloadable archive in this session.")
    if not saw_filebase:
        raise DownloadError("The Forum did not show a Filebase link after sign-in. Check Filebase access in your ORCA Forum account.")
    raise DownloadError(
        f"The Filebase did not list {filename} among the releases available to this session."
    )


def _faccts_get(session, url, *, archive=False):
    """Use the portal session only on its own origin. A vendor CDN gets a plain GET."""
    for _ in range(6):
        parts = urlsplit(url)
        if parts.scheme != "https" or not parts.hostname or parts.username or parts.password:
            raise DownloadError("FACCTs supplied an unsupported download address.")
        options = dict(stream=True, timeout=(10, 120), allow_redirects=False)
        if parts.netloc == urlsplit(FACCTS).netloc:
            response = session.get(url, **options)
        elif archive:
            # Preparing directly keeps customer cookies, credentials and Referer
            # out of a request to the storage host named by the vendor.
            response = session.send(requests.Request("GET", url).prepare(), **options)
        else:
            raise DownloadError("The FACCTs portal requested an external sign-in.")
        if not response.is_redirect:
            try:
                response.raise_for_status()
            except requests.HTTPError:
                response.close()
                raise
            return response, url
        url = urljoin(url, response.headers["Location"])
        response.close()
    raise DownloadError("Too many redirects from the FACCTs download portal.")


def _faccts_archive(session, username, password, filename, progress):
    progress("Opening FACCTs Customer Downloads…")
    with _network_stage("Opening FACCTs Customer Downloads"):
        response, login_url = _faccts_get(session, FACCTS_DOWNLOADS)
        form = _document(response).select_one('form[method="post" i]:has(input[type=password])')
    action = urljoin(login_url, form.get("action", "")) if form is not None else ""
    if (form is None or urlsplit(action)[:3] != urlsplit(FACCTS_LOGIN)[:3]
            or not form.select_one('input[name=username]') or not form.select_one('input[name=password]')):
        raise DownloadError("The FACCTs customer sign-in form has changed.")
    fields = {el["name"]: el.get("value", "") for el in form.select("input[type=hidden][name]")}
    fields.update(username=username, password=password, came_from="/customer")
    progress("Signing in to FACCTs Customer Downloads…")
    with _network_stage("FACCTs customer sign-in"), session.post(
        action, data=fields, headers={"Referer": login_url},
        timeout=(10, 60), allow_redirects=False,
    ) as reply:
        reply.raise_for_status()
        if reply.is_redirect:
            url = urljoin(action, reply.headers["Location"])
            doc = None
        else:
            url = action
            doc = _document(reply)
    progress(f"Looking for {filename} in FACCTs Customer Downloads…")
    queue = deque([url])
    seen = set()
    while queue and len(seen) < 8:
        url = queue.popleft()
        if url in seen:
            continue
        seen.add(url)
        if doc is None:
            with _network_stage("Reading FACCTs Customer Downloads"):
                response, url = _faccts_get(session, url)
                doc = _document(response)
        if doc.select_one('form:has(input[type=password])'):
            raise DownloadError("FACCTs returned its sign-in form. Check the account message in FACCTs Customer Login.")
        for link in doc.select("a[href]"):
            href = urljoin(url, link["href"])
            target = urlsplit(href)
            label = link.get_text(" ", strip=True)
            names = (label, link.get("download"), link.get("title"), unquote(target.path.rsplit("/", 1)[-1]))
            if filename in names:
                with _network_stage("Opening the FACCTs archive"):
                    response, _ = _faccts_get(session, href, archive=True)
                return response
            if (target.netloc == urlsplit(FACCTS).netloc
                    and label.lower() in {"downloads", "orca", "orca downloads", "download orca", "orca 6.1.1"}
                    and href not in seen and "logout" not in target.path.lower()):
                queue.append(href)
        doc = None
    raise DownloadError(f"FACCTs Customer Downloads did not list the selected archive {filename} for this account.")


def download_archive(variables, username="", password="", *, progress=None, provider="forum"):
    """Download on Apply and publish a private file only after its SHA-256 matches."""
    if provider not in ("faccts", "forum"):
        raise DownloadError("Choose an ORCA download account provider.")
    progress = progress or (lambda message: None)
    target = cache_path(variables)
    expected = variables["local_orca_archive_sha256"]
    if target.is_file():
        progress("Verifying the cached ORCA archive…")
        with target.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() == expected:
                return target
    source = site_source()
    if not source and not (username and password):
        raise DownloadError(
            "Enter the account details for your selected ORCA download provider."
        )
    with _network_stage("Transferring the ORCA archive"):
        with requests.Session() as session:
            if source:
                if urlsplit(source).scheme != "https":
                    raise DownloadError(
                        "The configured ORCA distribution source must use HTTPS."
                    )
                progress("Contacting the authorized ORCA distribution source…")
                response = session.get(
                    source, timeout=(10, 120), stream=True, allow_redirects=False
                )
                if response.is_redirect:
                    response.close()
                    raise DownloadError(
                        "The configured source must point to the authorized HTTPS archive."
                    )
                response.raise_for_status()
            elif provider == "faccts":
                response = _faccts_archive(session, username, password, target.name, progress)
            else:
                response = _forum_archive(session, username, password, target.name, progress)
            with response:
                if "html" in response.headers.get("Content-Type", "").lower():
                    raise DownloadError(
                        "The download link returned a web page. Check for a sign-in or licence prompt in your download provider."
                    )
                progress("Downloading the ORCA archive and checking its SHA-256…")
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
    return target
