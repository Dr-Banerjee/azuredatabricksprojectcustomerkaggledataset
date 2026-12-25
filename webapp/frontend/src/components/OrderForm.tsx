import { useMemo, useState, type FormEvent } from "react";
import { getApiErrorMessage } from "../api/ordersApi";
import {
  BRAZIL_STATES,
  PAYMENT_LABELS,
  PRODUCT_CATEGORIES,
} from "../data/catalog";
import { useCreateOrder } from "../hooks/useCreateOrder";
import {
  PAYMENT_TYPES,
  type CreateOrderPaymentInput,
  type PaymentType,
} from "../types/orderEvent";

interface PaymentDraft {
  payment_type: PaymentType;
  payment_installments: string;
  payment_value: string;
}

const emptyPayment = (): PaymentDraft => ({
  payment_type: "credit_card",
  payment_installments: "1",
  payment_value: "",
});

export function OrderForm() {
  const createOrder = useCreateOrder();
  const [category, setCategory] = useState("electronics");
  const [price, setPrice] = useState("149.90");
  const [freight, setFreight] = useState("19.50");
  const [city, setCity] = useState("sao paulo");
  const [state, setState] = useState("SP");
  const [score, setScore] = useState("5");
  const [title, setTitle] = useState("");
  const [message, setMessage] = useState("");
  const [payments, setPayments] = useState<PaymentDraft[]>([emptyPayment()]);

  const orderTotal = useMemo(() => {
    const parsedPrice = Number(price);
    const parsedFreight = Number(freight);
    if (!Number.isFinite(parsedPrice) || !Number.isFinite(parsedFreight)) {
      return 0;
    }
    return Number((parsedPrice + parsedFreight).toFixed(2));
  }, [price, freight]);

  function updatePayment(index: number, patch: Partial<PaymentDraft>) {
    setPayments((current) =>
      current.map((payment, paymentIndex) =>
        paymentIndex === index ? { ...payment, ...patch } : payment,
      ),
    );
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();

    const paymentPayload: CreateOrderPaymentInput[] = payments.map((payment) => ({
      payment_type: payment.payment_type,
      payment_installments: Number(payment.payment_installments),
      payment_value:
        payment.payment_value.trim() === "" && payments.length === 1
          ? orderTotal
          : Number(payment.payment_value),
    }));

    createOrder.mutate({
      customer_city: city,
      customer_state: state,
      order_status: "delivered",
      items: [
        {
          product_category_en: category,
          price: Number(price),
          freight_value: Number(freight),
        },
      ],
      payments: paymentPayload,
      review: {
        review_score: Number(score),
        review_comment_title: title,
        review_comment_message: message,
      },
    });
  }

  return (
    <section className="panel">
      <h2>New live order</h2>
      <p className="lede">
        The form sends the plan 5.2 Event-JSON fields. The backend adds
        `event_id`, `event_timestamp`, and live IDs before publishing to Event
        Hubs.
      </p>

      <form className="order-form" onSubmit={handleSubmit}>
        <label>
          Product category
          <select
            value={category}
            onChange={(event) => setCategory(event.target.value)}
          >
            {PRODUCT_CATEGORIES.map((item) => (
              <option key={item} value={item}>
                {item}
              </option>
            ))}
          </select>
        </label>

        <div className="grid-2">
          <label>
            Price (BRL)
            <input
              type="number"
              min="0"
              step="0.01"
              required
              value={price}
              onChange={(event) => setPrice(event.target.value)}
            />
          </label>
          <label>
            Freight (BRL)
            <input
              type="number"
              min="0"
              step="0.01"
              required
              value={freight}
              onChange={(event) => setFreight(event.target.value)}
            />
          </label>
        </div>

        <div className="grid-2">
          <label>
            Customer city
            <input
              required
              value={city}
              onChange={(event) => setCity(event.target.value)}
            />
          </label>
          <label>
            Customer state
            <select
              value={state}
              onChange={(event) => setState(event.target.value)}
            >
              {BRAZIL_STATES.map((item) => (
                <option key={item} value={item}>
                  {item}
                </option>
              ))}
            </select>
          </label>
        </div>

        <fieldset>
          <legend>Payments</legend>
          <p className="hint">
            Order total: {orderTotal.toFixed(2)} BRL. Add a second row for split
            payments such as credit card + voucher.
          </p>
          {payments.map((payment, index) => (
            <div className="payment-row" key={`payment-${index}`}>
              <label>
                Payment type
                <select
                  value={payment.payment_type}
                  onChange={(event) =>
                    updatePayment(index, {
                      payment_type: event.target.value as PaymentType,
                    })
                  }
                >
                  {PAYMENT_TYPES.map((type) => (
                    <option key={type} value={type}>
                      {PAYMENT_LABELS[type]}
                    </option>
                  ))}
                </select>
              </label>
              <label>
                Installments
                <input
                  type="number"
                  min="1"
                  step="1"
                  required
                  value={payment.payment_installments}
                  onChange={(event) =>
                    updatePayment(index, {
                      payment_installments: event.target.value,
                    })
                  }
                />
              </label>
              <label>
                Payment value
                <input
                  type="number"
                  min="0"
                  step="0.01"
                  required={payments.length > 1}
                  placeholder={
                    payments.length === 1 ? orderTotal.toFixed(2) : "0.00"
                  }
                  value={payment.payment_value}
                  onChange={(event) =>
                    updatePayment(index, { payment_value: event.target.value })
                  }
                />
              </label>
              {payments.length > 1 ? (
                <button
                  type="button"
                  className="ghost"
                  onClick={() =>
                    setPayments((current) =>
                      current.filter((_, paymentIndex) => paymentIndex !== index),
                    )
                  }
                >
                  Remove
                </button>
              ) : null}
            </div>
          ))}
          <button
            type="button"
            className="ghost"
            onClick={() => setPayments((current) => [...current, emptyPayment()])}
          >
            Add payment
          </button>
        </fieldset>

        <label>
          Review score
          <select
            value={score}
            onChange={(event) => setScore(event.target.value)}
          >
            {[1, 2, 3, 4, 5].map((value) => (
              <option key={value} value={value}>
                {value === 1 ? "1 star" : `${value} stars`}
              </option>
            ))}
          </select>
        </label>

        <label>
          Review title
          <input
            value={title}
            onChange={(event) => setTitle(event.target.value)}
            placeholder="Verpackung beschädigt"
          />
        </label>

        <label>
          Review text
          <textarea
            rows={4}
            value={message}
            onChange={(event) => setMessage(event.target.value)}
            placeholder="Das Produkt kam zu spät an und der Karton war stark eingedrückt."
          />
        </label>

        <button type="submit" disabled={createOrder.isPending}>
          {createOrder.isPending ? "Sending…" : "Send order to Event Hubs"}
        </button>
      </form>

      {createOrder.isError ? (
        <p className="status error">{getApiErrorMessage(createOrder.error)}</p>
      ) : null}

      {createOrder.isSuccess ? (
        <div className="status success">
          <p>
            Sent event <code>{createOrder.data.event.event_id}</code>
          </p>
          <pre>{JSON.stringify(createOrder.data.event, null, 2)}</pre>
        </div>
      ) : null}
    </section>
  );
}
