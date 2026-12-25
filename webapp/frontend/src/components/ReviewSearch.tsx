import { useState, type FormEvent } from "react";
import { getApiErrorMessage } from "../api/ordersApi";
import { useReviewSearch } from "../hooks/useReviewSearch";
import type { SearchMode } from "../types/reviewSearch";

const EXAMPLE_QUERIES = [
  "Lieferung kam viel zu spät",
  "product arrived broken",
  "produto com defeito",
  "Test des gesamten Ablaufs",
];

export function ReviewSearch() {
  const search = useReviewSearch();
  const [query, setQuery] = useState(EXAMPLE_QUERIES[0]);
  const [mode, setMode] = useState<SearchMode>("vector");
  const [maxScore, setMaxScore] = useState("");

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    search.mutate({
      query: query.trim(),
      mode,
      maxReviewScore: maxScore ? Number(maxScore) : undefined,
      top: 5,
    });
  }

  return (
    <section className="panel search-panel">
      <h2>Review search</h2>
      <p className="lede">
        Searches the indexed Olist reviews by meaning. German and English
        queries also find Portuguese reviews. New web app reviews appear after
        the pipeline, the export and the indexer have run.
      </p>

      <form className="search-form" onSubmit={handleSubmit}>
        <label>
          Query
          <input
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            minLength={2}
            maxLength={500}
            required
          />
        </label>
        <div className="grid-2">
          <label>
            Mode
            <select
              value={mode}
              onChange={(event) => setMode(event.target.value as SearchMode)}
            >
              <option value="vector">Vector (meaning, any language)</option>
              <option value="hybrid">Hybrid (meaning + keywords)</option>
            </select>
          </label>
          <label>
            Max. stars
            <select
              value={maxScore}
              onChange={(event) => setMaxScore(event.target.value)}
            >
              <option value="">Any</option>
              {[1, 2, 3, 4, 5].map((score) => (
                <option key={score} value={score}>
                  {score} or fewer
                </option>
              ))}
            </select>
          </label>
        </div>
        <div className="example-queries">
          {EXAMPLE_QUERIES.map((example) => (
            <button
              key={example}
              type="button"
              className="ghost"
              onClick={() => setQuery(example)}
            >
              {example}
            </button>
          ))}
        </div>
        <button type="submit" disabled={search.isPending}>
          {search.isPending ? "Searching…" : "Search reviews"}
        </button>
      </form>

      {search.isError ? (
        <p className="status error">{getApiErrorMessage(search.error)}</p>
      ) : null}

      {search.isSuccess ? (
        search.data.results.length === 0 ? (
          <p className="status">No reviews found.</p>
        ) : (
          <ol className="search-results">
            {search.data.results.map((hit) => (
              <li key={hit.reviewId}>
                <p className="result-meta">
                  <span>{hit.reviewScore ?? "?"} ★</span>
                  <span>{hit.productCategory ?? "unknown"}</span>
                  <code>{hit.orderId}</code>
                  <span className="result-score">{hit.score.toFixed(3)}</span>
                </p>
                <p>{hit.reviewText}</p>
              </li>
            ))}
          </ol>
        )
      ) : null}
    </section>
  );
}
