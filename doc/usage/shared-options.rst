Shared options
=========================

Both ``subset`` and ``get`` commands provide these options. Some options are available in other functions as well, in the latter it will be indicated:

Option ``--overwrite`` and ``--skip-existing``
************************************************

By default, if the files already exist at the destination, new files will be created with a unique index (eg 'filename_(1).nc').

When ``--overwrite`` is specified, existing files will be overwritten.

When ``--skip-existing`` is specified, the download of files that already exist at the output destination will be skipped.

The ``status`` and ``message`` in the response can indicate if the toolbox has overwritten or skipped a file.
See in :ref:`Response types documentation <response-types>` the ``status`` and ``message`` fields for more information about request statuses.

.. note::
    The two options are mutually exclusive i.e. they cannot be used together.

Option ``--create-template``
*********************************

This option creates a file in your current directory containing the request parameters.
If specified, no other action will be performed. The file created will depend on the command used:

- ``subset``

  **Example:**

  .. code-block:: bash

     copernicusmarine subset --create-template

  **Returns:**

  .. program-output:: cd "$(mktemp -d)" && copernicusmarine subset --create-template
     :shell:
     :language: text

- ``get``

  **Example:**

  .. code-block:: bash

     copernicusmarine get --create-template

  **Returns:**

  .. program-output:: cd "$(mktemp -d)" && copernicusmarine get --create-template
     :shell:
     :language: text

Option ``--request-file``
*********************************

This option allows you to specify request parameters in a provided JSON file, which is useful for batch processing. You can use the following templates or create new ones with the ``--create-template`` option.

- Template for ``subset`` data request:

  .. code-block:: json

    {
      "dataset_id": "cmems_mod_glo_phy_anfc_0.083deg_P1M-m",
      "start_datetime": "2023-10-01",
      "end_datetime": "2023-11-01",
      "minimum_longitude": -15,
      "maximum_longitude": -10,
      "minimum_latitude": 75,
      "maximum_latitude"  : 90,
      "minimum_depth": 1,
      "maximum_depth": 10,
      "variables": ["siconc"],
      "output_directory": "copernicusmarine_data",
      "overwrite": false
    }

  **Example:**

  .. code-block:: bash

     copernicusmarine subset --request-file subset_template.json

- Template for ``get`` data request:

  .. code-block:: json

    {
        "dataset_id": "cmems_mod_ibi_phy-temp_my_0.027deg_P1Y-m",
        "dataset_version": null,
        "dataset_part": null,
        "username": null,
        "password": null,
        "no_directories": false,
        "filter": "*01yav_temp_200[0-2]*",
        "regex": null,
        "output_directory": "copernicusmarine_data",
        "file_list": null,
        "sync": false,
        "sync_delete": false,
        "index_parts": false,
        "disable_progress_bar": false,
        "overwrite": false,
        "log_level": "INFO"
    }

  **Example:**

  .. code-block:: bash

     copernicusmarine get --request-file get_template.json


If you set an option both in the request file and as a direct argument, the value provided as a direct argument will be used.


Option ``--credentials-file``
*********************************

You can use the ``--credentials-file`` option to specify a credentials file. The file can be either ``.copernicusmarine-credentials``, ``motuclient-python.ini``, ``.netrc``, or ``_netrc``.

When using the option ``--check-credentials-valid`` with the ``login`` command, the ``--credentials-file`` option can be used the same way as with the ``subset`` and ``get`` commands.

.. _dataset-version:

Option ``--dataset-version``
*********************************

This option allows you to fetch a specific version of the dataset, which is particularly useful to maintain operational consistency when updates affect the chosen dataset.

**Example:**

.. code:: bash

    copernicusmarine get --dataset-id cmems_mod_glo_phy_anfc_0.083deg-sst-anomaly_P1M-m --filter "*202501*" --dataset-version 202411 --dry-run > response.json

**Returns:**

.. program-output:: copernicusmarine get --dataset-id cmems_mod_glo_phy_anfc_0.083deg-sst-anomaly_P1M-m --filter "*202501*" --dataset-version 202411 --dry-run --disable-progress-bar > /dev/null
   :shell:
   :language: text


The version of dataset can be found through the ``describe`` command.

It is possible to specify the dataset version in the dataset ID using the format ``datasetID_version``.
However, this is not recommended. Prefer using the ``dataset_version`` argument or the ``--dataset-version`` option instead.

A warning will be raised if the dataset version is specified in the dataset ID.
An error will be raised if the dataset version is specified both in the dataset ID and via the ``--dataset-version`` option.


Here is an example of specifying the version in the dataset ID, which is not recommended:

.. code:: python

  import copernicusmarine

  copernicusmarine.get(
      dataset_id="cmems_mod_ibi_phy-temp_my_0.027deg_P1D-m_202511", dry_run=True
  )

And here is an example of specifying the version using the ``dataset_version`` argument, which is preferred:

.. code:: python

  import copernicusmarine

  copernicusmarine.get(
      dataset_id="cmems_mod_ibi_phy-temp_my_0.027deg_P1D-m",
      dataset_version="202511",
      dry_run=True,
  )

Option ``--dataset-part``
*********************************

Use this option to fetch a specific part of the chosen dataset version.
The parts of the dataset can be found through the ``describe`` command.

**Example:**

.. code:: bash

    copernicusmarine get -i cmems_obs-ins_blk_phybgcwav_mynrt_na_irr --dataset-part history --dry-run > response.json

**Returns:**

.. program-output:: copernicusmarine get -i cmems_obs-ins_blk_phybgcwav_mynrt_na_irr --dataset-part history --dry-run --disable-progress-bar > /dev/null
   :shell:
   :language: text


Option ``--response-fields`` or ``-r``
***********************************************

This option allows to choose the fields that will be included in the metadata of the query. The fields are separated by commas.
It is useful to reduce the size of the amount of information in the response.
If requested ``-r all``, all fields will be included. If requested ``-r none``, no fields will be included.

.. note::
    There are several behavior depending on the options used:

    - If ``--response-fields`` is used then the requested fieds will be returned in the response.
    - If ``--dry-run`` is used, all the fields will be returned in the response.
    - By default, the response will include only the status code and status message of the request.

**Example:**

.. code:: bash

    copernicusmarine get -i cmems_mod_nws_bgc-pft_my_7km-3D-diato_P1M-m --dry-run -r https_url,file_size

**Returns:** (Only the two first files are shown)

.. program-output:: copernicusmarine get -i cmems_mod_nws_bgc-pft_my_7km-3D-diato_P1M-m --dry-run -r https_url,file_size --disable-progress-bar --log-level QUIET
   :nostderr:
   :ellipsis: 10
   :language: text

The ``get`` command returns the following fields:

.. program-output:: python -c "from copernicusmarine.core_functions.fields_query_builder import return_available_fields; from copernicusmarine import ResponseGet; print(sorted(return_available_fields(ResponseGet)))"

The ``subset`` command returns the following fields:

.. program-output:: python -c "from copernicusmarine.core_functions.fields_query_builder import return_available_fields; from copernicusmarine import ResponseSubset; print(sorted(return_available_fields(ResponseSubset)))"

.. note::

  This option is only relevant for the command line interface.

.. _dry-run:

Option ``--dry-run``
*********************************

This option allows you to simulate the command without actually executing it.
It is useful for checking the command's behavior before running it and to be able to access some metadata about the request.
When used, the toolbox will by default, send the full return response of the command.

**Example:**

.. code:: bash

      copernicusmarine subset -i cmems_mod_ibi_phy_anfc_0.027deg-3D_P1D-m -v thetao --dry-run

**Returns:**

.. program-output:: copernicusmarine subset -i cmems_mod_ibi_phy_anfc_0.027deg-3D_P1D-m -v thetao --dry-run
   :language: text

See :ref:`Response types documentation <response-types>` for more information about the response you can expect.


.. _log-level:

Option ``--log-level``
*********************************

Set the level of detail printed to the console by the command, based on the standard logging library. Available values are: ``[DEBUG|INFO|WARN|ERROR|CRITICAL|QUIET]``.

Also available for the ``login`` and the ``describe`` function.

All logs of the library are by default logged in stderr. The outputs of the commands which details can be found in :ref:`the response types documentation <response-types>`, are sent to stdout.

.. note::
    For versions <=1.2.4, all logs are sent to stdout by default.
