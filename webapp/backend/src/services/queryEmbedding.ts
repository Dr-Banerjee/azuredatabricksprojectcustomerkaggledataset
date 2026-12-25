import path from "node:path";
import { env, pipeline, type FeatureExtractionPipeline } from "@huggingface/transformers";

// ONNX version of the model that created the document vectors in Databricks.
// Vectors from a different model would not be comparable.
const MODEL_NAME = "Xenova/multilingual-e5-small";

// Cache the downloaded model inside the backend folder, node_modules is cleared on npm ci
env.cacheDir = path.resolve(import.meta.dirname, "../../.model-cache");

let extractorPromise: Promise<FeatureExtractionPipeline> | undefined;

function getExtractor(): Promise<FeatureExtractionPipeline> {
  // Load once, the first call downloads the model (about 120 MB)
  extractorPromise ??= pipeline("feature-extraction", MODEL_NAME, { dtype: "q8" });
  return extractorPromise;
}

export async function embedQuery(query: string): Promise<number[]> {
  const extractor = await getExtractor();
  // E5 models expect "query: " before search queries and "passage: " before documents
  const output = await extractor(`query: ${query}`, { pooling: "mean", normalize: true });
  return Array.from(output.data as Float32Array);
}
