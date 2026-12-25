import { useMutation } from "@tanstack/react-query";
import { simulateOrders } from "../api/ordersApi";

export function useSimulateOrders() {
  return useMutation({
    mutationFn: simulateOrders,
  });
}
