import { extractJson } from "./extract-json";
import { mockStream, type MockBehavior, type MockState } from "./anthropic-mock";

export interface GenerateInput {
  /** Drives the mock streaming client (see anthropic-mock.ts). */
  behavior: MockBehavior;
  /** Hands the finished draft to the next pipeline stage. May reject. */
  advanceToNextStage: () => Promise<void>;
  /** Returns true once the draft passes review. Scripted by callers/tests. */
  reviewPasses: (attempt: number) => boolean;
}

export interface GenerateResult {
  status: "ok" | "error";
  attempts: number;
}

const MAX_REVISIONS = 3;
const MAX_STREAM_RETRIES = 5;

function isRetriableStreamError(err: unknown): boolean {
  if (err instanceof Error && err.message === "No fenced JSON block found") {
    return true;
  }
  return (
    typeof err === "object" &&
    err !== null &&
    "status" in err &&
    (err as { status: number }).status === 429
  );
}

async function streamAndExtract(
  behavior: MockBehavior,
  state: MockState,
): Promise<boolean> {
  for (let i = 0; i < MAX_STREAM_RETRIES; i++) {
    try {
      const text = await mockStream(behavior, state);
      extractJson(text);
      return true;
    } catch (err) {
      if (!isRetriableStreamError(err) || i === MAX_STREAM_RETRIES - 1) {
        return false;
      }
    }
  }
  return false;
}

/**
 * Runs one content-generation pass: stream a draft, extract it, revise until it
 * passes review, then hand off to the next stage.
 *
 * This is a faithful (stripped-down) reproduction of the real pipeline — and it
 * ships with three real bugs from that pipeline. Your job is to fix them so the
 * test suite passes. See the README for the symptoms. (Do not edit the tests.)
 */
export async function generate(input: GenerateInput): Promise<GenerateResult> {
  const state: MockState = { calls: 0 };

  const streamed = await streamAndExtract(input.behavior, state);
  if (!streamed) {
    return { status: "error", attempts: 0 };
  }

  let attempt = 0;
  while (!input.reviewPasses(attempt)) {
    if (attempt >= MAX_REVISIONS) {
      return { status: "error", attempts: attempt };
    }
    attempt += 1;
  }

  try {
    await input.advanceToNextStage();
  } catch {
    return { status: "error", attempts: attempt };
  }

  return { status: "ok", attempts: attempt };
}

export { MAX_REVISIONS };
