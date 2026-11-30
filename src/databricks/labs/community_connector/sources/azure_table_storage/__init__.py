"""Azure Table Storage source connector."""

from databricks.labs.community_connector.sources.azure_table_storage.azure_table_storage import (
    AzureTableStorageLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class AzureTableStorageDataSource(LakeflowSource):
    _lakeflow_connect_cls = AzureTableStorageLakeflowConnect


__all__ = ["AzureTableStorageLakeflowConnect", "AzureTableStorageDataSource"]
