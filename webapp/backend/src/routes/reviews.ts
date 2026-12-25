import { Router } from "express";
import { z } from "zod";
import { formatZodIssues } from "../validation/schemas.js";
import { SearchNotConfiguredError, searchReviews } from "../services/reviewSearch.js";

const reviewSearchSchema = z.object({
  query: z.string().trim().min(2).max(500),
  mode: z.enum(["hybrid", "vector"]).default("hybrid"),
  maxReviewScore: z.number().int().min(1).max(5).optional(),
  top: z.number().int().min(1).max(20).default(5),
});

export const reviewsRouter = Router();

reviewsRouter.post("/reviews/search", async (req, res) => {
  const parsed = reviewSearchSchema.safeParse(req.body);
  if (!parsed.success) {
    res.status(400).json({
      error: "Search request is invalid.",
      details: formatZodIssues(parsed.error),
    });
    return;
  }

  try {
    const results = await searchReviews(parsed.data);
    res.json({ results });
  } catch (error) {
    if (error instanceof SearchNotConfiguredError) {
      res.status(503).json({ error: error.message });
      return;
    }
    throw error;
  }
});
