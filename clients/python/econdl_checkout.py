"""The two paths of the library's own workstation for econdl/_catalog.py. This file is in the repository, NOT in the package
(pyproject.toml names only the folder econdl; tests/test_client_package_paths.py proves it on the built package).

After the econ self-hosting cutover (docs/ECON_SELF_HOSTING_PLAN.md) there is one catalogue, the build. The updater
and the tools read it through econdl from this checkout, so they get this rule without setting anything - an
environment variable would let a run that forgets it read another catalogue (core/cutover.py says the same for its
flag). tests/test_catalog_path.py pins both equal to core.cutover.FLAG_PATH and core.catalog_path.BUILD_PATH."""
CUTOVER_FLAG = r"C:\ProgramData\econ\CUTOVER"
BUILD_DB = r"E:\research\econfindatalibrary\data\catalog.db"
