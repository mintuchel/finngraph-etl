from __future__ import annotations

from io import BytesIO
from zipfile import ZipFile

from pipelines.common.clients.http import HttpClient, endpoint_must_exist

MASTER_URLS = {
    "KOSPI": "https://new.real.download.dws.co.kr/common/master/kospi_code.mst.zip",
    "KOSDAQ": "https://new.real.download.dws.co.kr/common/master/kosdaq_code.mst.zip",
}


def fetch_master(client: HttpClient, exchange: str) -> bytes:
    """zip 안의 .mst 원본 바이트(cp949)를 반환한다."""
    with endpoint_must_exist("pipelines/stocks/extractors/kis_master.py"):
        body = client.get_bytes(MASTER_URLS[exchange])
    archive = ZipFile(BytesIO(body))
    names = [name for name in archive.namelist() if name.endswith(".mst")]
    if len(names) != 1:
        raise RuntimeError(f"{exchange} 마스터 zip에서 .mst 하나를 기대했으나 {names}")
    return archive.read(names[0])
