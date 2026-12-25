"""Creates the Azure AI Search objects that index the exported Olist reviews.

Objects:
  olist-reviews-index     the searchable reviews and their vectors
  olist-reviews-source    reads the JSON Lines files in the landing container
  olist-reviews-indexer   copies new and changed files into the index

The script can be run again. Existing objects are updated, not duplicated.
Every run rebuilds the index from the current export. The indexer cannot delete
single documents when one file holds many reviews, so a rebuild is the reliable
way to drop reviews that disappeared from Gold. Rebuilding a few thousand
documents takes well under a minute.

Setup:
  pip install -r tools/requirements.txt

The Azure CLI login (az login) needs read access to the Key Vault secret.
"""

import argparse
import sys
import time

from azure.core.credentials import AzureKeyCredential
from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
from azure.identity import AzureCliCredential
from azure.keyvault.secrets import SecretClient
from azure.search.documents.indexes import SearchIndexClient, SearchIndexerClient
from azure.search.documents.indexes.models import (
    FieldMapping,
    HnswAlgorithmConfiguration,
    HnswParameters,
    HighWaterMarkChangeDetectionPolicy,
    IndexingParameters,
    IndexingParametersConfiguration,
    SearchableField,
    SearchField,
    SearchFieldDataType,
    SearchIndex,
    SearchIndexer,
    SearchIndexerDataContainer,
    SearchIndexerDataSourceConnection,
    SimpleField,
    VectorSearch,
    VectorSearchProfile,
)

ADMIN_KEY_SECRET = "ai-search-admin-key"

INDEX_NAME = "olist-reviews-index"
DATA_SOURCE_NAME = "olist-reviews-source"
INDEXER_NAME = "olist-reviews-indexer"

# Must match the output size of intfloat/multilingual-e5-small
EMBEDDING_DIMENSIONS = 384

# Folder inside the landing container, written by 01_export_reviews_to_blob
EXPORT_FOLDER = "search_export"

# How long to wait for one indexer run before giving up
RUN_TIMEOUT_SECONDS = 900


def build_index():
    # filterable = usable in conditions like "review_score le 2"
    # sortable   = usable to order results
    # Both cost storage, so they are only on where needed.
    fields = [
        # review_id comes from the file content, so a review keeps its key
        # even when a new export writes it to a different file
        SimpleField(name="review_id", type=SearchFieldDataType.STRING, key=True, filterable=True),
        SimpleField(name="order_id", type=SearchFieldDataType.STRING, filterable=True),
        SimpleField(name="product_id", type=SearchFieldDataType.STRING, filterable=True),
        SimpleField(name="product_category_en", type=SearchFieldDataType.STRING, filterable=True),
        SimpleField(name="review_score", type=SearchFieldDataType.INT32, filterable=True, sortable=True),
        SimpleField(
            name="review_creation_date",
            type=SearchFieldDataType.DATE_TIME_OFFSET,
            filterable=True,
            sortable=True,
        ),
        # The Portuguese analyzer matches word forms, e.g. "entrega" and "entregas"
        SearchableField(name="review_full_text", analyzer_name="pt-BR.microsoft"),
        # The review text as a vector. stored=False skips a copy that is only needed
        # to return the raw numbers in results.
        SearchField(
            name="content_vector",
            type="Collection(Edm.Single)",
            searchable=True,
            hidden=True,
            stored=False,
            vector_search_dimensions=EMBEDDING_DIMENSIONS,
            vector_search_profile_name="reviews-vector-profile",
        ),
    ]

    # HNSW links similar vectors in a graph, so a query is not compared to every review.
    # Cosine measures how close two vectors point, i.e. how similar the texts are.
    vector_search = VectorSearch(
        algorithms=[
            HnswAlgorithmConfiguration(name="reviews-hnsw", parameters=HnswParameters(metric="cosine"))
        ],
        profiles=[
            VectorSearchProfile(
                name="reviews-vector-profile", algorithm_configuration_name="reviews-hnsw"
            )
        ],
    )
    return SearchIndex(name=INDEX_NAME, fields=fields, vector_search=vector_search)


def build_data_source(storage_account, subscription_id, resource_group):
    # ResourceId makes the search service connect with its managed identity.
    # The identity needs the Storage Blob Data Reader role on the storage account.
    connection = (
        f"ResourceId=/subscriptions/{subscription_id}"
        f"/resourceGroups/{resource_group}"
        f"/providers/Microsoft.Storage/storageAccounts/{storage_account};"
    )
    return SearchIndexerDataSourceConnection(
        name=DATA_SOURCE_NAME,
        type="adlsgen2",
        connection_string=connection,
        # query limits the indexer to the export folder
        container=SearchIndexerDataContainer(name="landing", query=EXPORT_FOLDER),
        # Files changed after the last run are picked up by their LastModified time
        data_change_detection_policy=HighWaterMarkChangeDetectionPolicy(
            high_water_mark_column_name="metadata_storage_last_modified"
        ),
        # No deletion detection policy: it does not work when one file holds many documents.
        # Removed reviews disappear because every run rebuilds the index.
    )


def build_indexer():
    return SearchIndexer(
        name=INDEXER_NAME,
        data_source_name=DATA_SOURCE_NAME,
        target_index_name=INDEX_NAME,
        parameters=IndexingParameters(
            # Fail the run on the first bad document instead of skipping it silently
            max_failed_items=0,
            configuration=IndexingParametersConfiguration(
                # One JSON object per line, each line becomes one document
                parsing_mode="jsonLines",
                data_to_extract="contentAndMetadata",
            ),
        ),
        # Without this mapping the document key would be the file path, not the review
        field_mappings=[FieldMapping(source_field_name="review_id", target_field_name="review_id")],
    )


def wait_for_run(indexer_client):
    deadline = time.time() + RUN_TIMEOUT_SECONDS
    while time.time() < deadline:
        result = indexer_client.get_indexer_status(INDEXER_NAME).last_result
        if result and result.status not in ("inProgress", "reset"):
            return result
        time.sleep(10)
    raise TimeoutError(f"Indexer did not finish within {RUN_TIMEOUT_SECONDS} seconds.")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--search-endpoint", required=True, help="https://<search-service>.search.windows.net")
    parser.add_argument("--key-vault-url", required=True, help="https://<key-vault>.vault.azure.net")
    parser.add_argument("--resource-group", required=True, help="Resource group of the storage account")
    parser.add_argument("--storage-account", required=True, help="ADLS Gen2 account with the landing container")
    parser.add_argument("--subscription-id", required=True)
    args = parser.parse_args()

    # The admin key is read from Key Vault at runtime and never printed
    cli_credential = AzureCliCredential()
    admin_key = SecretClient(args.key_vault_url, cli_credential).get_secret(ADMIN_KEY_SECRET).value
    credential = AzureKeyCredential(admin_key)

    index_client = SearchIndexClient(args.search_endpoint, credential)
    indexer_client = SearchIndexerClient(args.search_endpoint, credential)

    # Rebuild from scratch, see the module docstring
    try:
        index_client.delete_index(INDEX_NAME)
        print(f"Deleted index {INDEX_NAME}")
    except ResourceNotFoundError:
        pass

    index_client.create_or_update_index(build_index())
    print(f"Index ready:       {INDEX_NAME}")

    indexer_client.create_or_update_data_source_connection(
        build_data_source(args.storage_account, args.subscription_id, args.resource_group)
    )
    print(f"Data source ready: {DATA_SOURCE_NAME}")

    indexer_client.create_or_update_indexer(build_indexer())
    print(f"Indexer ready:     {INDEXER_NAME}")

    # Forgets which files were already read, the new index is empty
    indexer_client.reset_indexer(INDEXER_NAME)

    try:
        indexer_client.run_indexer(INDEXER_NAME)
    except HttpResponseError as error:
        # Creating the indexer already starts a run, a second start right after can be rejected
        print(f"Run request not accepted, waiting for the current run: {error.message}")

    result = wait_for_run(indexer_client)
    print(f"\nLast run:  {result.status}")
    print(f"Processed: {result.item_count}")
    print(f"Failed:    {result.failed_item_count}")
    for error in (result.errors or [])[:5]:
        print(f"  {error.key}: {error.error_message}")

    # Storage numbers lag a few minutes behind the upload
    stats = index_client.get_index_statistics(INDEX_NAME)
    print(f"Documents in index: {stats.document_count}")
    print(f"Index storage:      {stats.storage_size / 1024 / 1024:.2f} MB")

    if result.status != "success":
        sys.exit(1)


if __name__ == "__main__":
    main()
