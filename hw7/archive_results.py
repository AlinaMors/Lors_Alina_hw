"""Archive the updated lake after the sink and verification have completed."""
import zipfile
from common import locate_lake, ROOT


def main():
    lake = locate_lake()
    output = ROOT / 'iceberg_tables_hw7.zip'
    temp = output.with_suffix('.tmp')
    with zipfile.ZipFile(temp, 'w', compression=zipfile.ZIP_DEFLATED, compresslevel=3) as archive:
        for path in sorted(lake.rglob('*')):
            if path.is_file():
                archive.write(path, path.relative_to(lake.parent).as_posix())
    with zipfile.ZipFile(temp) as archive:
        if archive.testzip() is not None:
            raise ValueError('Archive CRC error')
    temp.replace(output)
    print(f'Updated Iceberg archive: {output}')


if __name__ == '__main__':
    main()
