Installation
============

Requirements
------------

* Python 3.12 or later (CI tested on Python 3.12, 3.13, and 3.14)
* PostgreSQL database server (for production job queues)
* Core Python packages: ``sqlalchemy>=2.0``, ``tqdm``, ``psycopg`` (requires system ``libpq``; see note below)
* Optional geospatial dataset checks (``gdal_image``, ``gdal_vector``, ``hdf5``): ``rsgispy`` via the ``geospatial`` extra

pip (from source)
-----------------

``pb_process_tools`` is packaged with ``pyproject.toml``. From the repository root directory:

.. code-block:: bash

    pip install .

Pure-Python ``psycopg`` requires ``libpq`` on the system (for example ``brew install libpq`` on macOS, ``apt install libpq5`` on Debian/Ubuntu, or via conda-forge). If ``libpq`` is unavailable, you can also install ``pip install "psycopg[binary]"``.

To install optional geospatial support (``rsgispy``), development tools, or documentation builders:

.. code-block:: bash

    pip install ".[geospatial]"
    pip install ".[dev]"
    pip install ".[docs]"

Conda
-----

You can also install dependencies via conda-forge (add ``rsgispy`` if using GDAL/HDF5 dataset validation)::

    conda install -c conda-forge sqlalchemy tqdm psycopg
    # Optional geospatial checks:
    # conda install -c conda-forge rsgispy

and then install ``pb_process_tools`` with ``pip install . --no-deps``.

Database Configuration
----------------------

v4.2.1 uses PostgreSQL exclusively for production job queues (SQLite queue support was removed in v4.0.0).
Provide a SQLAlchemy PostgreSQL connection URL (``postgresql+psycopg://...``) either:

1. In a text file passed via ``db_conn_file`` / ``--dbfile``::

    postgresql+psycopg://username:password@hostname:5432/database_name

2. Or via the ``PBPT_DB_CONN_STR`` environment variable::

    export PBPT_DB_CONN_STR="postgresql+psycopg://username:password@hostname:5432/database_name"

Singularity / Apptainer
-----------------------

When executing workflows inside a container on an HPC cluster, pass ``--singularity`` (and optionally ``--sing_paths``) to ``pbpt_gen_template`` to automatically wrap worker invocations and load the ``singularity`` module in generated Slurm batch scripts::

    singularity build au-eoed.sif docker://petebunting/au-eoed