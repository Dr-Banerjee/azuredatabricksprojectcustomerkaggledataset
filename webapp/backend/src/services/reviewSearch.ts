import { AzureKeyCredential, SearchClient } from "@azure/search-documents";
import { config } from "../config.js";
import { embedQuery } from "./queryEmbedding.js";

export interface ReviewDocument {
  review_id: string;
  order_id: string | null;
  product_id: string | null;
  product_category_en: string | null;
  review_score: number | null;
  review_creation_date: Date | null;
  review_full_text: string | null;
  // Only used for searching, the vector itself is never returned
  content_vector?: number[];
}

export interface ReviewHit {
  reviewId: string;
  orderId: string | null;
  productCategory: string | null;
  reviewScore: number | null;
  reviewText: string | null;
  score: number;
}

export interface ReviewSearchRequest {
  query: string;
  mode: "hybrid" | "vector";
  maxReviewScore?: number;
  top: number;
}

export class SearchNotConfiguredError extends Error {
  constructor() {
    super(
      "Search is not configured. Set AZURE_SEARCH_ENDPOINT and AZURE_SEARCH_QUERY_KEY in webapp/backend/.env.",
    );
    this.name = "SearchNotConfiguredError";
  }
}

let client: SearchClient<ReviewDocument> | undefined;

function getClient(): SearchClient<ReviewDocument> {
  if (!config.searchEndpoint || !config.searchQueryKey) {
    throw new SearchNotConfiguredError();
  }
  // The query key can only read the index, unlike the admin key
  client ??= new SearchClient<ReviewDocument>(
    config.searchEndpoint,
    config.searchIndexName,
    new AzureKeyCredential(config.searchQueryKey),
  );
  return client;
}

export async function searchReviews(request: ReviewSearchRequest): Promise<ReviewHit[]> {
  const searchClient = getClient();
  const vector = await embedQuery(request.query);

  // "le" means less than or equal in the OData filter syntax
  const filter =
    request.maxReviewScore === undefined
      ? undefined
      : `review_score le ${request.maxReviewScore}`;

  // hybrid: keyword search and vector search, Azure merges both rankings
  // vector: compares meaning only, works across languages
  const response = await searchClient.search(
    request.mode === "hybrid" ? request.query : undefined,
    {
      filter,
      top: request.top,
      select: ["review_id", "order_id", "product_category_en", "review_score", "review_full_text"],
      vectorSearchOptions: {
        queries: [
          {
            kind: "vector",
            vector,
            fields: ["content_vector"],
            // Hybrid search fetches more candidates so there is enough to merge
            kNearestNeighborsCount: request.mode === "hybrid" ? 50 : request.top,
          },
        ],
      },
    },
  );

  const hits: ReviewHit[] = [];
  for await (const result of response.results) {
    hits.push({
      reviewId: result.document.review_id,
      orderId: result.document.order_id,
      productCategory: result.document.product_category_en,
      reviewScore: result.document.review_score,
      reviewText: result.document.review_full_text,
      score: result.score,
    });
  }
  return hits;
}
