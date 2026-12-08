# SIESTA development installation

The SIESTA frontend is an explicit preview selection while its modernization
and plugin fork are under review. To resolve a selected immutable application
revision alongside the normal EMPA apps, use the notebook Python:

```bash
python scripts/install-empa-apps.py --dry-run \
  --with-siesta c397ef1d526c5e20b215be1771cc1d5a91cda06c
```

The argument must be a full 40-character commit from
`nanotech-empa/aiidalab-empa-siesta`; moving branch names are rejected. After
reviewing the plan, omit `--dry-run` to install. Without `--with-siesta`, the
normal app selection is unchanged. This preview does not create an additional
application Python environment or install scientific executables.

The example pins the December 8 review snapshot of
[the frontend PR](https://github.com/nanotech-empa/aiidalab-empa-siesta/pull/1).
It is a preview, not a release recommendation: the
[plugin cutoff review](https://github.com/nanotech-empa/aiida_siesta_plugin/pull/1)
must be resolved before scientific acceptance. Select the newly reviewed commit
if that companion PR changes.

Once the frontend is installed, EMPA Setup recognizes its launcher and its
`siestaApp` distribution and selects the SIESTA Code requirements from the paired
catalog. The SIESTA catalog branch provides native Linux ARM64 and Intel/AMD
recipes, a shared checked MPI dependency and Sasha's Spack installation guide.

During review, use the companion `feature/siesta-runtimes` catalog checkout from
[the SIESTA catalog PR](https://github.com/nanotech-empa/aiidalab-alps-files/pull/21),
which builds on the existing Tigu Spack deployment PR.
The standard recommended catalog gains SIESTA when the companion change is
merged. Cluster Code registration waits for Sasha's accepted shared installation,
module name and executable prefix; private QA paths are not production defaults.
