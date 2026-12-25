import { useMutation } from "@tanstack/react-query";
import { createOrder } from "../api/ordersApi";
import type { CreateOrderRequest } from "../types/orderEvent";

export function useCreateOrder() {
  return useMutation({
    mutationFn: (payload: CreateOrderRequest) => createOrder(payload),
  });
}
