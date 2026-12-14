# Optional SIESTA installation

On a fresh AiiDAlab instance, follow the [Docker prerequisites](recreate-personal-docker.md)
and use the notebook Python with the installer from EMPA Setup's `main` branch.
Run the following from the root of the Setup checkout.

```bash
python scripts/install-empa-apps.py --dry-run \
  --with-siesta 08335c57ba9d51ff170a53a7922740b35c20eedb
```

Review the plan, then omit `--dry-run` to install. This bootstrap manages the
whole EMPA app set. It requires Python 3.12 or newer, AiiDA 2.9.4 or newer
in the 2.x series and AiiDAlab 26.9.0 or newer.

The example uses the merged [SIESTA workbench](https://github.com/nanotech-empa/aiidalab-empa-siesta/pull/1)
and its pinned [EMPA plugin](https://github.com/nanotech-empa/aiida_siesta_plugin/pull/1).
The app argument must be a full 40-character commit from
`nanotech-empa/aiidalab-empa-siesta`. With this option, the installer takes
a snapshot of EMPA Setup from `main` so the recommended catalog includes
SIESTA. Without the option, the usual tagged Setup release and app selection
are unchanged.

After installation, reload the app tabs. In EMPA Setup choose
**Recommended for this Setup**, **SIESTA** and **Localhost**. Inspect
the plan before applying updates. This step installs or reuses the native
executable and registers the AiiDA Code. The application and plugin use
the notebook Python environment.

The [runtime catalog](https://github.com/nanotech-empa/aiidalab-alps-files/pull/21)
includes Linux ARM64 and Intel/AMD recipes with a checked shared MPI dependency.
For Tigu, wait for Sasha's accepted shared installation, module name and
executable prefix before registering the cluster Code.
