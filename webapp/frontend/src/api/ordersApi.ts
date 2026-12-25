import axios from "axios";
import type {
  ApiErrorBody,
  CreateOrderRequest,
  CreateOrderResponse,
  SimulateOrdersResponse,
} from "../types/orderEvent";

export const apiClient = axios.create({
  baseURL: import.meta.env.VITE_API_BASE_URL ?? "",
  headers: {
    "Content-Type": "application/json",
  },
  timeout: 20000,
});

export function getApiErrorMessage(error: unknown): string {
  if (axios.isAxiosError<ApiErrorBody>(error)) {
    const details = error.response?.data?.details
      ?.map((detail) => `${detail.path}: ${detail.message}`)
      .join("; ");
    return details
      ? `${error.response?.data.error} ${details}`
      : (error.response?.data?.error ?? error.message);
  }

  if (error instanceof Error) {
    return error.message;
  }

  return "Unexpected error.";
}

export async function createOrder(
  payload: CreateOrderRequest,
): Promise<CreateOrderResponse> {
  const { data } = await apiClient.post<CreateOrderResponse>(
    "/api/orders",
    payload,
  );
  return data;
}

export async function simulateOrders(): Promise<SimulateOrdersResponse> {
  const { data } = await apiClient.post<SimulateOrdersResponse>("/api/simulate");
  return data;
}
