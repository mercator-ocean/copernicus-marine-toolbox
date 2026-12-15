import fnmatch
import re
from pathlib import Path

import pytest

import copernicusmarine
from tests.test_utils import (
    execute_in_terminal,
    get_all_files_in_folder_tree,
    remove_extra_logging_prefix_info,
)


def get_path_to_request_file(filename: str):
    return Path("tests/resources/request_files", filename + ".json")


def build_command(filepath: Path, command: str):
    return [
        "copernicusmarine",
        f"{command}",
        "--request-file",
        f"{filepath}",
        "--overwrite",
    ]


class TestRequestFiles:
    def test_subset_request_with_request_file_with_comments(self, tmp_path):
        file_content = """
{
  "dataset_id": "METOFFICE-GLO-SST-L4-NRT-OBS-SST-V2", // This is a comment
  // Another comment
  "dataset_version": "default",
  "end_datetime": "2026-01-21",
  /**
   * This is a block comment
   */
  "maximum_latitude": 0.1,
  "maximum_longitude": 0.1,
  "minimum_latitude": 0.0,
  "minimum_longitude": 0.0,
  "service": "arco-geo-series",
  "start_datetime": "2025-01-01",
  "variables": ["analysed_sst"]
}
"""

        filepath = tmp_path / "request_file.json"
        filepath.write_text(file_content, encoding="utf-8")

        command = build_command(filepath, "subset")
        command += [
            "--output-directory",
            f"{tmp_path}",
            "-r",
            "all",
            "--dry-run",
        ]

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 0
        assert 'Selected dataset version: "default"' in self.output.stderr

    def test_subset_request_with_request_file(self, tmp_path):
        # TODO: add a snapshot of the result: ncdump or str(dataset)
        # problem is that it is difficult to have sorting
        # and stable snapshots
        filepath = get_path_to_request_file(
            "test_subset_request_with_request_file"
        )

        command = build_command(filepath, "subset")
        command += [
            "--output-directory",
            f"{tmp_path}",
            "-r",
            "all",
        ]

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 0
        assert 'Selected dataset version: "default"' in self.output.stderr

    def test_subset_request_without_subset(self):
        filepath = get_path_to_request_file(
            "test_subset_request_without_subset"
        )

        command = build_command(filepath, "subset")

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 1
        assert (
            "Missing subset option. Try 'copernicusmarine subset --help'."
            in self.output.stderr
        )
        assert (
            "To retrieve a complete dataset, please use instead: "
            "copernicusmarine get --dataset-id "
            "METOFFICE-GLO-SST-L4-NRT-OBS-SST-V2"
        ) in self.output.stderr

    def test_subset_request_with_dataset_not_in_catalog(self):
        filepath = get_path_to_request_file(
            "test_subset_request_with_dataset_not_in_catalog"
        )

        command = build_command(filepath, "subset")

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 1

    def test_subset_error_when_forced_service_does_not_exist(self):
        filepath = get_path_to_request_file(
            "test_subset_error_when_forced_service_does_not_exist"
        )

        command = build_command(filepath, "subset")

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 1
        error_msg = "Service not available: Available services for dataset: "
        services = "['geoseries', 'timeseries']"
        assert error_msg + services in self.output.stderr

    def test_get_download_s3_with_wildcard_filter_and_regex(self, tmp_path):
        filepath = get_path_to_request_file(
            "test_get_download_s3_with_wildcard_filter_and_regex"
        )

        command = build_command(filepath, "get")
        command += [
            "--output-directory",
            f"{tmp_path}",
        ]

        self.output = execute_in_terminal(command)
        downloaded_files = get_all_files_in_folder_tree(folder=tmp_path)
        assert self.output.returncode == 0
        assert len(downloaded_files) == 5

        for filename in downloaded_files:
            assert (
                fnmatch.fnmatch(filename, "*_200[45]*.nc")
                or re.match(".*_(2001|2002|2003).*.nc", filename) is not None
            )

    def test_get_download_no_files(self, tmp_path):
        filepath = get_path_to_request_file("test_get_download_no_files")

        command = build_command(filepath, "get")
        command += [
            "--output-directory",
            f"{tmp_path}",
            "--dry-run",
        ]

        self.output = execute_in_terminal(command)
        assert "No data to download" in self.output.stderr
        assert self.output.returncode == 0

    def test_get_request_with_request_file(self, tmp_path):
        filepath = get_path_to_request_file(
            "test_get_request_with_request_file"
        )

        command = build_command(filepath, "get")
        command += [
            "--output-directory",
            f"{tmp_path}",
            "--dry-run",
        ]

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 0

    def test_get_request_with_one_wrong_attribute(self, tmp_path):
        filepath = get_path_to_request_file(
            "test_get_request_with_one_wrong_attribute"
        )

        command = build_command(filepath, "get")
        command += [
            "--output-directory",
            f"{tmp_path}",
            "--dry-run",
        ]

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 0

    def test_subset_request_wrong_typings(self):
        filepath = get_path_to_request_file("test_subset_wrong_typings")

        command = build_command(filepath, "subset") + ["--dry-run"]

        self.output = execute_in_terminal(command)
        assert self.output.returncode == 1
        assert "Invalid request in file" in self.output.stderr

    def test_subset_works_deprecated_options(self):
        filepath = get_path_to_request_file(
            "test_subset_works_deprecated_options"
        )

        command = build_command(filepath, "subset") + ["--dry-run"]
        self.output = execute_in_terminal(command)
        assert self.output.returncode == 0
        assert "'force_download' has been deprecated" in self.output.stderr
        assert "'motu_api_request' has been deprecated" in self.output.stderr

    def test_subset_create_template(self):
        self.when_template_is_created()
        self.and_it_runs_correctly()

    def when_template_is_created(self):
        command = ["copernicusmarine", "subset", "--create-template"]

        self.output = execute_in_terminal(command)
        print(self.output.stderr)
        print(remove_extra_logging_prefix_info(self.output.stderr))
        assert (
            "Template created at: subset_template.json"
            == remove_extra_logging_prefix_info(self.output.stderr)
        )
        assert Path("subset_template.json").is_file()

    def and_it_runs_correctly(self):
        command = [
            "copernicusmarine",
            "subset",
            "--request-file",
            "./subset_template.json",
            "--dry-run",
        ]

        self.output = execute_in_terminal(command)

        assert self.output.returncode == 0

    def test_get_template_creation(self):
        command = ["copernicusmarine", "get", "--create-template"]

        self.output = execute_in_terminal(command)

        assert (
            "Template created at: get_template.json"
            == remove_extra_logging_prefix_info(self.output.stderr)
        )
        assert Path("get_template.json").is_file()

    def test_get_template_creation_with_extra_arguments(self):
        command = [
            "copernicusmarine",
            "get",
            "--create-template",
            "--no-directories",
        ]

        self.output = execute_in_terminal(command)

        assert (
            "Other options passed with create template: no_directories"
            == remove_extra_logging_prefix_info(self.output.stderr)
        )

    def test_dataset_id_option_is_overridden(self):
        with pytest.raises(copernicusmarine.DatasetNotFound):
            copernicusmarine.get(
                dataset_id="wrong_dataset_id",
                request_file=get_path_to_request_file(
                    "test_get_request_with_request_file"
                ),
                dry_run=True,
            )

        with pytest.raises(copernicusmarine.DatasetNotFound):
            copernicusmarine.subset(
                dataset_id="wrong_dataset_id",
                request_file=get_path_to_request_file(
                    "test_subset_request_with_request_file"
                ),
                dry_run=True,
            )
