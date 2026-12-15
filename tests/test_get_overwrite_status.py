import os
from datetime import datetime, timedelta, timezone

from copernicusmarine.core_functions.models import FileStatus
from copernicusmarine.download_functions.download_original_files import (
    _check_should_be_overwritten,
)

S3_FILENAME = (
    "s3://mdl-native-01/native/PRODUCT_ID/dataset_id_202105/2007/01/file.nc"
)
LOCAL_FILENAME = "PRODUCT_ID/dataset_id_202105/2007/01/file.nc"


def _check(tmp_path, size, last_modified, sync=False, overwrite=False):
    return _check_should_be_overwritten(
        filename=S3_FILENAME,
        size=size,
        last_modified_datetime=last_modified,
        directory_out=tmp_path,
        sync=sync,
        overwrite=overwrite,
        no_directories=False,
    )


def _create_local_file(tmp_path, content: bytes, modified: datetime):
    local_file = tmp_path / LOCAL_FILENAME
    local_file.parent.mkdir(parents=True)
    local_file.write_bytes(content)
    os.utime(local_file, (modified.timestamp(), modified.timestamp()))
    return local_file


class TestCheckShouldBeOverwritten:
    def test_sync_missing_file_is_not_overwritten(self, tmp_path):
        # Regression: a file that does not exist locally "needs to be synced"
        # but it is a new download, so it must be reported as DOWNLOADED
        should_overwrite = _check(
            tmp_path, 10, datetime.now(timezone.utc), sync=True
        )
        assert should_overwrite is False
        assert (
            FileStatus.get_status(ignore=False, overwrite=should_overwrite)
            == FileStatus.DOWNLOADED
        )

    def test_overwrite_missing_file_is_not_overwritten(self, tmp_path):
        assert (
            _check(tmp_path, 10, datetime.now(timezone.utc), overwrite=True)
            is False
        )

    def test_sync_outdated_local_file_is_overwritten(self, tmp_path):
        now = datetime.now(timezone.utc)
        _create_local_file(tmp_path, b"old", now - timedelta(days=2))
        assert _check(tmp_path, 3, now, sync=True) is True

    def test_sync_local_file_with_different_size_is_overwritten(
        self, tmp_path
    ):
        now = datetime.now(timezone.utc)
        _create_local_file(tmp_path, b"old", now)
        assert _check(tmp_path, 10, now - timedelta(days=2), sync=True)

    def test_sync_up_to_date_local_file_is_not_overwritten(self, tmp_path):
        now = datetime.now(timezone.utc)
        _create_local_file(tmp_path, b"new", now)
        assert _check(tmp_path, 3, now - timedelta(days=2), sync=True) is False

    def test_overwrite_existing_local_file_is_overwritten(self, tmp_path):
        now = datetime.now(timezone.utc)
        _create_local_file(tmp_path, b"new", now)
        assert _check(tmp_path, 3, now, overwrite=True) is True

    def test_no_option_existing_local_file_is_not_overwritten(self, tmp_path):
        now = datetime.now(timezone.utc)
        _create_local_file(tmp_path, b"new", now)
        assert _check(tmp_path, 3, now) is False
