import { useMutation } from "@tanstack/react-query";
import { apiClient } from "../api/ordersApi";
import type { ReviewSearchRequest, ReviewSearchResponse } from "../types/reviewSearch";

async function searchReviews(
  payload: ReviewSearchRequest,
): Promise<ReviewSearchResponse> {
  // The first search loads the embedding model in the backend and can take a while
  const { data } = await apiClient.post<ReviewSearchResponse>(
    "/api/reviews/search",
    payload,
    { timeout: 120000 },
  );
  return data;
}

export function useReviewSearch() {
  return useMutation({ mutationFn: searchReviews });
}
