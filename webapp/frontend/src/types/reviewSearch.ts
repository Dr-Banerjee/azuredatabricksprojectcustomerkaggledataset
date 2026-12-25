export type SearchMode = "hybrid" | "vector";

export interface ReviewSearchRequest {
  query: string;
  mode: SearchMode;
  maxReviewScore?: number;
  top: number;
}

export interface ReviewHit {
  reviewId: string;
  orderId: string | null;
  productCategory: string | null;
  reviewScore: number | null;
  reviewText: string | null;
  score: number;
}

export interface ReviewSearchResponse {
  results: ReviewHit[];
}
