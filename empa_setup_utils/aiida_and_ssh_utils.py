import os
import re
import selectors
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path

import yaml
from aiida import load_profile
from aiida.manage.configuration import get_profile
from aiida.orm import (
    CalcJobNode,
    Code,
    Computer,
    Node,
    QueryBuilder,
    StructureData,
    User,
    WorkChainNode,
    load_computer,
    load_node,
)

from .connection_help import print_connection_help
from .runtime_metadata import verified_code_metadata, verified_remote_provider
from .string_utils import normalize_text, relabel, to_camel_case


def run_command(command, max_retries=5, verbose=False):
    """Return combined human diagnostics; structured consumers use capture."""
    result = run_command_capture(command, max_retries=max_retries, verbose=verbose)
    output = "\n".join(
        part.strip() for part in (result.stdout, result.stderr) if part.strip()
    )
    return output, result.returncode == 0


def run_command_capture(command, max_retries=5, verbose=False):
    """Keep stdout/stderr separate while retaining strict SSH and retry policy."""
    command = list(command)
    if command and command[0] in {"ssh", "scp"}:
        command[1:1] = [
            "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
            "-oConnectTimeout=20", "-oServerAliveInterval=15",
            "-oServerAliveCountMax=2",
        ]
    elif command and command[0] == "ssh-keyscan":
        command[1:1] = ["-T", "20"]
    network = bool(command and command[0] in {"ssh", "scp", "ssh-keyscan"})
    retries = max_retries if network else 1
    for attempt in range(retries):
        try:
            result = subprocess.run(
                command, check=True, capture_output=True, text=True,
                stdin=subprocess.DEVNULL, timeout=3600 if network else 600,
            )
            if verbose:
                print(f"✅ Command executed successfully: {command}")
            return result
        except (OSError, subprocess.TimeoutExpired) as error:
            return subprocess.CompletedProcess(command, 1, "", str(error))
        except subprocess.CalledProcessError as error:
            stdout, stderr = error.stdout or "", error.stderr or ""
            diagnostic = "\n".join(part for part in (stdout, stderr) if part)
            if verbose:
                print(f"❌ Error executing command: {diagnostic}")
            if "Connection closed by remote host" in diagnostic and attempt < retries - 1:
                if verbose:
                    print(f"🔄 Retrying in 5 seconds... (Attempt {attempt + 1}/{retries})")
                time.sleep(5)
            else:
                return subprocess.CompletedProcess(command, error.returncode, stdout, stderr)
    return subprocess.CompletedProcess(command, 1, "", "Command attempts exhausted.")

def compare_computer_configuration(computer_name, repository_computer_data):
    """
    Compares the setup and config of a computer in AiiDA against stored values.
    """
    repository_setup = repository_computer_data.get("setup", {})
    repository_config = repository_computer_data.get("config", {})
    
    if not repository_setup:
        return False, f"❌ Computer '{computer_name}' not found in config.yml!<br>"

    with tempfile.TemporaryDirectory() as tmpdir:
        setup_export_file = os.path.join(tmpdir, "setup.yml")
        config_export_file = os.path.join(tmpdir, "config.yml")
        commands = [
            ["verdi", "computer", "export", "setup", computer_name, setup_export_file],
            ["verdi", "computer", "export", "config", computer_name, config_export_file],
        ]

        for cmd in commands:
            output, success = run_command(cmd)
            if not success:
                return False, f"❌ Error exporting AiiDA computer setup/config: {output}<br>"

        with open(setup_export_file, "r") as file:
            exported_setup = yaml.safe_load(file)
        with open(config_export_file, "r") as file:
            exported_config = yaml.safe_load(file)

    for entry in repository_setup:
        #str1, str2 = remove_placeholders(normalize_text(str(repository_setup[entry])), normalize_text(str(exported_setup.get(entry, ""))))
        str1 = normalize_text(str(repository_setup[entry]))
        str2 = normalize_text(str(exported_setup.get(entry, "")))
        if str1 != str2:
            return False, f"⚠️ **Setup Differences:** {entry}<br>"

    for entry in repository_config:
        #str1, str2 = remove_placeholders(normalize_text(str(repository_config[entry])), normalize_text(str(exported_config.get(entry, ""))))
        str1 = normalize_text(str(repository_config[entry]))
        str2 = normalize_text(str(exported_config.get(entry, "")))
        if str1 != str2:
            return False, f"⚠️ **Config Differences:** {entry}<br>"

    return True, "✅ No differences found! The stored configuration matches AiiDA.<br>"

def compare_code_configuration(code_label, repository_code_data):
    """
    Compares the setup of an AiiDA code against stored values.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        export_file = os.path.join(tmpdir, "export.yml")

        output, success = run_command(["verdi", "code", "export", code_label, export_file])
        if not success:
            return False, f"❌ Error exporting AiiDA code setup: {output}<br>"

        with open(export_file, "r") as file:
            exported_setup = yaml.safe_load(file)

    for entry in repository_code_data:
        if entry in {"runtime_checks", "manifest", "architectures", "deployments", "install_help", "runtime_receipt", "_runtime_extras", "_checked_code_extras", "_runtime_manifest", "runtime_provider"}:
            continue
        
        #str1, str2 = remove_placeholders(normalize_text(str(repository_code_data[entry])), normalize_text(str(exported_setup.get(entry, ""))))
        str1 = normalize_text(str(repository_code_data[entry]))
        str2 = normalize_text(str(exported_setup.get(entry, "")))
        if str1 != str2:
            return False, f"⚠️ **Setup Differences:** {entry}<br>"
    
    if repository_code_data.get("runtime_receipt") or repository_code_data.get("runtime_provider"):
        try:
            expected = verified_code_metadata(repository_code_data, run_command)
            expected.update(verified_remote_provider(repository_code_data, run_command))
        except (OSError, ValueError, KeyError, TypeError) as error:
            return False, f"⚠️ Runtime receipt is unavailable or changed: {error}<br>"
        from aiida.orm import load_code
        stored = load_code(code_label)
        if any(stored.base.extras.get(key, None) != value for key, value in expected.items()):
            return False, "⚠️ Runtime registration metadata differs.<br>"
    manifest_spec = repository_code_data.get("manifest")
    if manifest_spec:
        from aiida.orm import load_code
        stored = load_code(code_label).base.extras.get(manifest_spec["extra"], {})
        if stored.get("source_sha256") != manifest_spec["source_sha256"]:
            return False, "⚠️ Worker manifest identity differs.<br>"
    return True, f"✅ No differences found! The stored configuration for {code_label} matches AiiDA.<br>"

def aiida_computers():
    result_msg = ""
    active_computers = set()
    not_active_computers = set()
    user = User.collection.get(email=get_profile().default_user_email)
    qb = QueryBuilder()
    qb.append(Computer,project=["label","id"])
    for comp in qb.all():
        computer = load_computer(comp[1])
        enabled = computer.is_user_enabled(user=user)
        if enabled:
            active_computers.add(comp[0])
        else:
            not_active_computers.add(comp[0])

    result_msg += f"✅ Active AiiDA computers: {'<br>'.join([f'✅{comp}' for comp in active_computers])}"
    result_msg += "<br>"
    result_msg += f"✅⬜ Not active AiiDA computers: {'<br>'.join([f'✅⬜{comp}' for comp in not_active_computers])}"
    result_msg += "<br>"

    return True, result_msg, active_computers, not_active_computers

def aiida_codes():
    result_msg = ""
    active_codes = set()
    not_active_codes = set()

    qb = QueryBuilder()
    qb.append(Code,project="id")
    for code in qb.all():
        the_code=load_node(code[0])
        if the_code.is_hidden:
            not_active_codes.add((the_code.label,(the_code.computer.label if the_code.computer else "portable"),code[0]))
        else:
            active_codes.add((the_code.label,(the_code.computer.label if the_code.computer else "portable"),code[0]))
            
    active_section = ('<br>'.join([f"✅ {code[0]}  PK: {str(code[1])}" for code in (active_codes or [])]) if active_codes else "None")
    not_active_section = ('<br>'.join([f"✅⬜{code[0]} PK: {str(code[1])}" for code in (not_active_codes or [])]) if not_active_codes else "None")


    result_msg += f"✅ Active AiiDA codes:<br> {active_section}"
    result_msg += "<br>"
    result_msg += f"✅⬜ Not active AiiDA codes:<br> {not_active_section}"
    result_msg += "<br>"
    return True, result_msg, active_codes, not_active_codes


def setup_aiida_computer(computer_name, config, hide=False, torelabel=False, install=False, grant=''):
    """
    Sets up an AiiDA computer using `verdi computer setup` and configures SSH.
    """

    relabeled = relabel(computer_name) if torelabel else computer_name
    commands = [["verdi", "computer", "relabel", computer_name, relabeled]] if torelabel else []    
    if hide:
        commands.append(["verdi", "computer", "disable", relabeled, get_profile().default_user_email])
        
    for command in commands:
        output, success = run_command(command)
        if not success:
            print(f"❌ Error relabelling/deactivating '{computer_name}': {output}")
            return False
    print(f"✅ Successfully relabeled/hidden computer '{computer_name}' to '{relabeled}'.")

    if install:
        setup = config["setup"]
        ssh_config = config["config"]
        setup_command = [
            "verdi", "computer", "setup",
            "--label", computer_name,
            "--hostname", setup["hostname"],
            "--description", setup["description"],
            "--transport", setup["transport"],
            "--scheduler", setup["scheduler"],
            "--shebang", setup["shebang"],
            "--work-dir", setup["work_dir"],
            "--mpirun-command", setup["mpirun_command"],
            "--mpiprocs-per-machine", str(setup["mpiprocs_per_machine"]),
            "--default-memory-per-machine", str(setup["default_memory_per_machine"]),
            "--prepend-text", setup["prepend_text"].replace('cscsaccount', grant),
            "--non-interactive",
        ] + (["--use-double-quotes"] if setup["use_double_quotes"] else ["--not-use-double-quotes"])
        
        output, success = run_command(setup_command)
        if not success:
            print(f"❌ Error setting up computer '{computer_name}': {output}")
            return False
        print(f"✅ Successfully set up computer '{computer_name}'.")
        
        if setup["transport"] == "core.local":
            output, success = run_command([
                "verdi", "computer", "configure", "core.local", computer_name, "--non-interactive",
            ])
            if not success:
                print(f"❌ Local transport configuration failed: {output}")
            return success

        if setup["transport"] == "core.ssh_async":
            command = [
                "verdi", "computer", "configure", "core.ssh_async", computer_name,
                "--host", ssh_config["host"],
                "--backend", ssh_config["backend"],
                "--safe-interval", str(ssh_config.get("safe_interval", 30.0)),
                "--max-io-allowed", str(ssh_config.get("max_io_allowed", 8)),
                "--authentication-script", "None",
                "--use-login-shell" if ssh_config.get("use_login_shell", True) else "--no-use-login-shell",
                "--non-interactive",
            ]
            output, success = run_command(command)
            if not success:
                print(f"❌ Asynchronous SSH configuration failed: {output}")
            return success

        configure_command = [
            "verdi", "computer", "configure", setup["transport"], computer_name,
            "--username", ssh_config["username"],
            "--port", str(ssh_config["port"]),
            "--look-for-keys" if ssh_config["look_for_keys"] else "--no-look-for-keys",
            "--key-filename", ssh_config["key_filename"],
            "--timeout", str(ssh_config["timeout"]),
            "--allow-agent" if ssh_config["allow_agent"] else "--no-allow-agent",
            "--compress" if ssh_config["compress"] else "--no-compress",
            "--gss-auth", str(ssh_config["gss_auth"]),
            "--gss-kex", str(ssh_config["gss_kex"]),
            "--gss-deleg-creds", str(ssh_config["gss_deleg_creds"]),
            "--gss-host", ssh_config["gss_host"],
            "--load-system-host-keys" if ssh_config["load_system_host_keys"] else "--no-load-system-host-keys",
            "--key-policy", ssh_config["key_policy"],
            "--use-login-shell" if ssh_config["use_login_shell"] else "--no-use-login-shell",
            "--safe-interval", str(ssh_config["safe_interval"]),
            "--non-interactive",
        ]

        # Conditionally append --proxy-jump if not empty
        if ssh_config.get("proxy_jump"):
            configure_command.extend(["--proxy-jump", ssh_config["proxy_jump"]])

        # Conditionally append --proxy-command if not empty
        if ssh_config.get("proxy_command"):
            configure_command.extend(["--proxy-command", ssh_config["proxy_command"]])

    
        output, success = run_command(configure_command)
        if not success:
            print(f"❌ Error configuring SSH for computer '{computer_name}': {output}")
            return False
        print(f"✅ Successfully configured SSH for computer '{computer_name}'.")        
    
        
    return True

def setup_aiida_code(code_name, code_config, hide=False, pktorelabel=False, install=False, identifier=None):
    """
    Sets up an AiiDA code using `verdi code create core.code.installed`.
    """
    # code_name pw-7.4:v2@daint.alps_s1267
    code = code_name.split("@")[0]
    computer = code_name.split("@")[1]
    runtime_extras = verified_code_metadata(code_config, run_command) if install else {}
    if install:
        runtime_extras.update(verified_remote_provider(code_config, run_command))
    capability_extras = {
        key: value for check in code_config.get("runtime_checks", [])
        for key, value in check.get("code_extras", {}).items()
    }
    if capability_extras and capability_extras != code_config.get("_checked_code_extras"):
        print(f"❌ The capability checks for '{code_name}' must pass before registration.")
        return False
    relabeled = relabel(code) if pktorelabel else code
    if pktorelabel:
        output, success = run_command(["verdi", "code", "relabel", str(pktorelabel), relabeled])
        if not success:
            print(f"❌ Error relabelling '{code_name}': {output}")
            return False
    
    if hide:
        if not (identifier or pktorelabel):
            raise ValueError("A code identifier is required for deactivation.")
        output, success = run_command(["verdi", "code", "hide", str(identifier or pktorelabel)])
        if not success:
            print(f"❌ Error hiding code '{code_name}': {output}")
            return False
    
    if install:
        # Validate again before creating the Code. Never bless an arbitrary
        # version string or leave a newly registered runtime invisible to the app.
        code_command = [
            "verdi", "code", "create", "core.code.installed",
            "--computer", computer, 
            "--filepath-executable", code_config["filepath_executable"],
            "--label", code, #relabeled,
            "--description", code_config["description"],
            "--default-calc-job-plugin", code_config["default_calc_job_plugin"],
            "--prepend-text", code_config.get("prepend_text", " "),
            "--append-text", code_config.get("append_text", " "),
            "--non-interactive",
        ] + (["--use-double-quotes"] if code_config.get("use_double_quotes", False) else ["--no-use-double-quotes"])
        
        if "with_mpi" in code_config:
            code_command.append("--with-mpi" if code_config["with_mpi"] else "--no-with-mpi")
        output, success = run_command(code_command)
        if not success:
            print(f"❌ Error setting up code '{code_name}': {output}")
            return False
        manifest = code_config.get("_runtime_manifest")
        if manifest:
            from aiida.orm import load_code
            load_code(code_name).base.extras.set(code_config["manifest"]["extra"], manifest)
        if runtime_extras:
            from aiida.orm import load_code
            load_code(code_name).base.extras.set_many(runtime_extras)
        print(f"✅ Successfully set up code '{code_name}'.")
    if capability_extras and (install or not (hide or pktorelabel)):
        from aiida.orm import load_code
        load_code(code_name).base.extras.set_many(capability_extras)
    return True
        
def check_ssh_config(config_path, config_from_yaml, ssh_settings=None):
    config_file = config_path / "config"
    msg=""
    reconfigure=[]
    all_up_to_date = True
    # Read the content of the config file
    try:
        with open(config_file, "r") as f:
            config_content = f.read()
            config_exist=True
    except FileNotFoundError:
        config_exist=False
        msg += f"Config file {config_file} not found. I will create it.<br>"
    
    for computer, details in config_from_yaml.items():
        setup = details.get("setup", {})
        config = details.get("config", {})

        hostname = setup.get("hostname")
        route = (ssh_settings or {}).get(details.get("ssh_host", config.get("host")), config)
        proxy_jump = route.get("proxy_jump", "")
        proxy_string = "Host " + proxy_jump if proxy_jump else ""

        # Check if hostname is in the config file
        need_to_update = True
        if config_exist:
            hostname_check = hostname in config_content if hostname else False
            proxy_check = proxy_string in config_content if proxy_jump else True  # Skip if empty
            if route.get("proxy_command"):
                proxy_check = route["proxy_command"] in config_content
            need_to_update = not (hostname_check and proxy_check)

        if need_to_update:
            all_up_to_date = False
            if config_exist:
                msg+=f"⚠️{hostname} not properly configured in .ssh/config.<br>"
            reconfigure.append(computer)
    if msg == "":
        msg = "✅ The .ssh/config seems to be OK.<br>"
    
    return all_up_to_date, msg, reconfigure

def update_ssh_config(config_path, ssh_config_data, rename=True):
    """Update app-managed host blocks, preserving unrelated SSH configuration."""
    config_path = Path(config_path)
    config_path.mkdir(parents=True, exist_ok=True)
    config_file = config_path / "config"
    if config_file.is_symlink():
        raise ValueError("SSH config is a symbolic link; review its destination before setup.")
    original = config_file.read_text() if config_file.exists() else ""
    remaining = original
    blocks = []
    for host, settings in ssh_config_data.items():
        begin = f"# BEGIN AiiDAlab Empa setup: {host}"
        end = f"# END AiiDAlab Empa setup: {host}"
        remaining = re.sub(
            rf"(?m)^{re.escape(begin)}\n.*?^{re.escape(end)}\n?",
            "", remaining, flags=re.DOTALL,
        )
        lines = [begin, f"Host {host}"]
        lines += [f"  {to_camel_case(key)} {value}" for key, value in settings.items()]
        lines += ["  BatchMode yes", "  StrictHostKeyChecking yes", end, ""]
        blocks.append("\n".join(lines))
    content = "\n".join(blocks) + "\n" + remaining.lstrip("\n")
    if content == original:
        return
    if original and rename:
        backup = config_path / f"config.backup-{datetime.now():%Y%m%d%H%M%S%f}"
        shutil.copy2(config_file, backup)
        print(f"✅ SSH config backup: {backup}")
    # Atomic replacement avoids a truncated configuration after interruption.
    with tempfile.NamedTemporaryFile(mode="w", dir=config_path, delete=False) as stream:
        temporary = Path(stream.name)
        stream.write(content)
    temporary.chmod(0o600)
    temporary.replace(config_file)
    print("✅ Updated selected SSH hosts; other entries are preserved.")


def ssh_failure_message(host, output):
    lower = output.lower()
    if "host key" in lower or "authenticity" in lower:
        action = "Verify the host key with your administrator. A changed trusted key is never accepted automatically."
    elif "permission denied" in lower or "passphrase" in lower or "password" in lower:
        action = "Renew the CSCS certificate in the MFA app, then retry. If your key has a passphrase, unlock it through your normal SSH agent."
    elif "resolve hostname" in lower:
        action = "Check the configured hostname and network/VPN; use daint.alps.cscs.ch for Daint."
    else:
        action = "Check network/VPN and the configured proxy, then inspect again."
    return f"SSH connection to {host} failed: {output}\n{action}"


def set_ssh(config, hosts, connection_guides=None):
    """
    Adds SSH host keys to known_hosts for the specified hosts.

    Args:
        config (dict): SSH configuration details from YAML.
        hosts (list): List of hosts to update in known_hosts.

    Returns:
        bool: True if SSH check succeeds, False otherwise.
    """
    
    def ssh_failed(computer):
        print_connection_help(computer, config[computer], connection_guides)
        return False

    for computer in hosts:
        proxy = config[computer]["config"].get("proxy_jump", "")
        remotehost = config[computer].get("ssh_host", config[computer]["setup"]["hostname"])

        if config[computer]["setup"].get("transport") == "core.local":
            continue
        if config[computer]["config"].get("proxy_command") or config[computer]["setup"].get("transport") == "core.ssh_async":
            output, ok = run_command(["ssh", remotehost, "true"])
            if not ok:
                print(ssh_failure_message(remotehost, output))
                print(f"For this custom proxy route, establish trusted host keys for its jump host and {remotehost} using your administrator's instructions, then retry.")
                return ssh_failed(computer)
            continue

        if proxy:
            print(f"🔄 Adding {proxy} to known_hosts...")
            ssh_keyscan_command = ["ssh-keyscan", "-H", proxy]
            if not add_to_known_hosts(ssh_keyscan_command):
                return ssh_failed(computer)

            print(f"🔄 Adding {remotehost} via {proxy} to known_hosts...")
            ssh_keyscan_command = ["ssh", proxy, "ssh-keyscan", remotehost]
            if not add_to_known_hosts(ssh_keyscan_command, hostname=remotehost):
                return ssh_failed(computer)
        else:
            print(f"🔄 Adding {remotehost} to known_hosts...")
            ssh_keyscan_command = ["ssh-keyscan", "-H", remotehost]
            if not add_to_known_hosts(ssh_keyscan_command):
                return ssh_failed(computer)

        ssh_check_command = ["ssh", remotehost, "true"]
        command_out, command_ok = run_command(ssh_check_command)
        if not command_ok:
            print(f"❌ {ssh_failure_message(remotehost, command_out)}")
            return ssh_failed(computer)

    return True


def add_to_known_hosts(ssh_keyscan_command, hostname=None):
    """
    Runs ssh-keyscan and appends the output to ~/.ssh/known_hosts.

    Args:
        ssh_keyscan_command (list): The command to run (split properly).
        hostname (str, optional): Host name OpenSSH will use for host-key
            lookup. This is needed when a scan performed through a proxy
            returns an internal IP address instead of the configured host name.

    Returns:
        bool: True if the command succeeds and returns host keys, False otherwise.
    """
    try:
        directory = Path(os.path.expanduser("~/.ssh"))
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "known_hosts"
        if path.is_symlink():
            raise ValueError("known_hosts is a symbolic link; review it before setup.")
        # Keep the empty file on failed first-time scans for backward compatibility.
        path.touch(exist_ok=True)
        scanned, success = run_command(ssh_keyscan_command)
        target = hostname or ssh_keyscan_command[-1]
        entries = []
        for line in scanned.splitlines():
            fields = line.split()
            if not line.startswith("#") and len(fields) >= 3 and fields[1].startswith(("ssh-", "ecdsa-", "sk-")):
                entries.append(" ".join([hostname or fields[0], *fields[1:3]]))
        if not success or not entries:
            print(f"❌ No usable host key returned for {target}: {scanned}")
            return False
        if path.stat().st_size:
            existing, found = run_command(["ssh-keygen", "-F", target, "-f", str(path)])
            if found:
                old_keys = {tuple(line.split()[1:3]) for line in existing.splitlines() if line and not line.startswith("#")}
                new_keys = {tuple(line.split()[1:3]) for line in entries}
                if not old_keys & new_keys:
                    print(f"❌ Trusted host key changed for {target}. Verify with your administrator.")
                    return False
                return True
        with path.open("a") as stream:
            stream.write("\n".join(entries) + "\n")
        return True
    except (OSError, ValueError) as error:
        print(f"❌ Error adding host keys: {error}")
        return False


def run_installation_command(arguments, timeout=3600):
    """Stream one owned installer and terminate its child group on timeout."""
    process = subprocess.Popen(
        arguments, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, start_new_session=True,
    )
    tail = ""
    deadline = time.monotonic() + timeout
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while selector.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(arguments, timeout)
                for key, _ in selector.select(min(remaining, 0.25)):
                    data = os.read(key.fd, 65536)
                    if not data:
                        selector.unregister(key.fileobj)
                        continue
                    text = data.decode("utf-8", errors="replace")
                    print(text, end="", flush=True)
                    tail = (tail + text)[-65536:]
        returncode = process.wait(timeout=max(0.01, deadline - time.monotonic()))
        return tail, returncode == 0
    except BaseException:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
        raise
    finally:
        process.stdout.close()


def execute_setup_tasks(tasks, config):
    """Run only the supporting installation tasks reviewed in the selection plan."""
    for task in tasks:
        computer = config["computers"][task["computer"]]
        host = computer.get("ssh_host", computer["setup"]["hostname"])
        print(f"🔄 Installing supporting files: {task['name']} on {host}")
        for entry in task.get("commands", []):
            command = entry.get("command")
            args = entry.get("arguments")
            if args is not None:
                if not isinstance(args, list) or not args or not all(isinstance(v, str) for v in args):
                    print("❌ Installation arguments must be a nonempty list of strings.")
                    return False
                args = ["ssh", host, shlex.join(args)] if entry["type"] == "ssh" else args
            else:
                args = ["ssh", host, command] if entry["type"] == "ssh" else shlex.split(command)
            try:
                if entry.get("stream") and entry["type"] == "local":
                    # The command has already streamed its diagnostic into the step log.
                    _, success = run_installation_command(args, entry.get("timeout", 3600))
                    output = ""
                else:
                    output, success = run_command(args)
            except (OSError, subprocess.TimeoutExpired) as error:
                output, success = str(error), False
            if not success:
                print(f"❌ Installation task {task['name']} failed." + (f"\n{output}" if output else ""))
                return False
    return True


def execute_custom_commands(yaml_commands):
    """Execute optional local and remote commands from the YAML file."""
    if "custom_commands" not in yaml_commands:
        print("✅ No custom commands defined.")
        return True

    custom_commands = yaml_commands["custom_commands"]
    for setup_name, commands in custom_commands.get("local_commands", {}).items():
        print(f"🔄 Executing local commands for {setup_name}...")
        for entry in commands:
            formatted_command = entry["command"]
            if not formatted_command.strip():
                continue
            output, success = run_command(shlex.split(formatted_command))
            if not success:
                print(f"❌ Failed to execute: {formatted_command}. Exiting, ask for help.")
                return False

    remote_commands = custom_commands.get("remote_commands", {})
    remotehost = remote_commands.get('remotehost')
    for setup_name, commands in remote_commands.items():
        if setup_name == "remotehost":
            continue
        print(f"🔄 Executing remote commands for {setup_name} on {remotehost}...")
        for entry in commands:
            formatted_command = entry["command"]
            if not formatted_command.strip():
                continue
            if entry["type"] == "ssh":
                command = ["ssh", remotehost, formatted_command]
            else:
                command = shlex.split(formatted_command)
            output, success = run_command(command)
            if not success:
                print(
                    f"❌ Failed to execute: {entry['type']} {formatted_command}. Exiting, ask for help."
                )
                return False
    return True
    
def parse_validity_time(public_key_file):
    """Parse the validity time from the output."""
    output = subprocess.run(
        ["ssh-keygen", "-L", "-f", public_key_file],
        encoding="utf-8",
        capture_output=True,
    ).stdout

    matched_line = (
        re.search(r"^.*{}.*$".format("Valid:"), output, flags=re.MULTILINE)
        .group(0)
        .split()
    )
    start = datetime.fromisoformat(matched_line[2])
    end = datetime.fromisoformat(matched_line[4])
    return start, end

def key_is_valid(public_key_file = ''):
    """Check if the key is valid."""
    if not public_key_file or not os.path.exists(public_key_file):
        return False
    try:
        start, end = parse_validity_time(public_key_file)
    except (AttributeError, IndexError, ValueError):
        return False
    if start < datetime.now() < end:
        return True
    else:
        return False
    
#### CHECK for old unfinished Workchains
def first_caller(node_pk, max_calls=5000):
    """
    Traces back to the first caller (root node) of a given node.
    
    :param node_pk: The PK of the node.
    :param max_calls: Maximum recursion depth to prevent infinite loops.
    :return: PK of the first caller.
    """
    num_calls = 0
    caller = node_pk
    while num_calls < max_calls:
        try:
            caller = load_node(caller).caller.pk
        except AttributeError:
            break  # No more parents, stop tracing
        num_calls += 1
    return caller

def get_structuredata_descendants(parent_pk):
    """
    Returns all StructureData nodes that are descendants of a given node.
    
    :param parent_pk: The PK of the parent node (e.g., WorkChain PK).
    :return: A list of StructureData node PKs.
    """
    qb = QueryBuilder()
    qb.append(Node, filters={'id': parent_pk}, tag='parent')
    qb.append(
        StructureData, 
        with_ancestors='parent',  # Search for descendants
        project=['id']  # Retrieve PKs only
    )
    return [entry[0] for entry in qb.all()]

def get_processes_with_structuredata_input(structure_pks):
    """
    Returns all CalcJob, WorkChain, and CalcFunction nodes that have 
    a given StructureData node as an input.
    
    :param structure_pks: List of StructureData PKs.
    :return: A list of process node PKs.
    """
    if not structure_pks:
        return []
    
    qb = QueryBuilder()
    qb.append(StructureData, filters={'id': {'in': structure_pks}}, tag='structure')
    qb.append(
        Node, 
        with_incoming='structure',  # Find nodes that receive the StructureData as input
        filters={'node_type': {'in': [
            'process.calculation.calcjob.CalcJobNode.',
            'process.workflow.workchain.WorkChainNode.',
            'process.calculation.function.CalcFunctionNode.'
        ]}},
        project=['id']  # Retrieve PKs only
    )
    return [entry[0] for entry in qb.all()]

def safe_to_delete(workchain_pk):
    """
    Determines if a WorkChainNode can be safely deleted.
    
    :param workchain_pk: The PK of the WorkChainNode.
    :return: True if it can be safely removed, False otherwise.
    """
    structure_pks = get_structuredata_descendants(workchain_pk)
    calcjobs = get_processes_with_structuredata_input(structure_pks)
    
    for job in calcjobs:
        if first_caller(job) != workchain_pk:
            return False
    return True

def get_old_unfinished_workchains(cutoffdays=30,reverse=False,paused=False):
    """
    Returns a formatted message with all WorkChainNodes that are older than 30 days and unfinished.
    
    :return: HTML formatted message with green (✅) and red (❌) indicators.
    """
    nodes = [WorkChainNode]
    project = ['id']
    if not load_profile():
        load_profile("default")
    cutoff_date = datetime.now() - timedelta(days=cutoffdays)
    filters = {
            'ctime': {'<': cutoff_date},  # Created more than x days ago
            'attributes.process_state': {'!in': ['finished', 'excepted', 'killed']}  # Not finished
        }
    if reverse:
        filters = {
            'ctime': {'>': cutoff_date},  # Created less than x days ago
            'attributes.process_state': {'!in': ['finished', 'excepted','killed']}  # Running or waiting
        }
    if paused:     
        nodes = [WorkChainNode, CalcJobNode]  
        project = ['id','attributes.paused'] 
        filters = {
            'ctime': {'>': cutoff_date},  # Created less than x days ago
            'attributes.process_state': {'!in': ['finished', 'excepted','killed']},# Running or waiting
            'attributes.paused': True  # Paused
        }
    qb = QueryBuilder()
    qb.append(
        nodes, 
        filters=filters,
        project=project  # Retrieve PKs only
    )
    
    old_unfinished = [entry[0] for entry in qb.all()]
    if not old_unfinished:
        return False,"<style='color: green;'>✅ No old unfinished WorkChainNodes found.<br>"
    
    if paused:
        msg = ' '.join(str(num) for num in old_unfinished)
        return True,msg
    msg = "<style='color: darkorange;'>⚠️ Found old unfinished WorkChains<br>"
    msg += "<p>Ask for help if you are unsure about removing them.</p><ul>"
    
    for pk in old_unfinished:
        if safe_to_delete(pk):
            msg += f"<li style='color: green;'>✅ WorkChain <strong>PK {pk}</strong> can be safely removed.</li>"
        else:
            msg += f"<li style='color: red;'>❌ WorkChain <strong>PK {pk}</strong> cannot be safely removed.</li>"
    
    msg += "</ul>"
    return True,msg
def play_paused_workchains(paused_workchains):
    """
    Replays paused workchains.
    
    :param paused_workchains: string of paused workchain PKs.
    """
    if not paused_workchains:
        return "No paused workchains to play.",True
    return run_command(["verdi", "process", "play"]+ paused_workchains.split())


def unfinished_processes_for_computers(computer_labels):
    """Return plain identifiers for unfinished users of affected Computer Codes."""
    if not computer_labels:
        return False, ""
    qb = QueryBuilder()
    qb.append(Computer, filters={"label": {"in": sorted(computer_labels)}}, tag="computer")
    qb.append(Code, with_computer="computer", tag="code")
    qb.append(
        Node, with_incoming="code",
        filters={
            "node_type": {"like": "process.%"},
            "attributes.process_state": {"!in": ["finished", "excepted", "killed"]},
        },
        project=["uuid", "label"],
    )
    rows = sorted(set((str(identifier), label) for identifier, label in qb.all()))
    return bool(rows), ", ".join(identifier for identifier, _ in rows)
