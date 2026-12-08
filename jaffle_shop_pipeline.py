import dlt
import os
from typing import Iterable

from dlt.sources import DltResource
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import HeaderLinkPaginator

os.environ["EXTRACT__WORKERS"] = "3" 
# os.environ["NORMALIZE__WORKERS"] = "3"
# os.environ["LOAD__WORKERS"] = "4"
# os.environ["DATA_WRITER__BUFFER_MAX_ITEMS"] = "10000"
# os.environ["DATA_WRITER__FILE_MAX_ITEMS"] = "20000"

BASE_URL = "https://jaffle-shop.scalevector.ai/api/v1"
PAGE_SIZE = 1000


@dlt.source(name="jaffle_shop")
def jaffle_shop_source() -> Iterable[DltResource]:
    client = RESTClient(
        base_url=BASE_URL,
        paginator=HeaderLinkPaginator(),
    )

    @dlt.resource(name="orders", primary_key="id", write_disposition="replace", parallelized=True)
    def orders():
        for page in client.paginate("orders", params={"page_size": PAGE_SIZE}):
            yield page

    @dlt.resource(name="customers", primary_key="id", write_disposition="replace", parallelized=True)
    def customers():
        for page in client.paginate("customers", params={"page_size": PAGE_SIZE}):
            yield page

    @dlt.resource(name="products", primary_key="sku", write_disposition="replace", parallelized=True)
    def products():
        for page in client.paginate("products", params={"page_size": PAGE_SIZE}):
            yield page

    return orders, customers, products


def run_pipeline() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="jaffle_shop_optimized",
        destination="duckdb",
        dataset_name="jaffle_shop",
    )
    load_info = pipeline.run(jaffle_shop_source())
    print(load_info)


if __name__ == "__main__":
    run_pipeline()
