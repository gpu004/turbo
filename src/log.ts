import { Cause, Effect, Logger } from "effect";
import type { QueueName } from "./domain";
import type { Shed } from "./model";

const LEVELS = {
  request_failed: "Error",
  commit_failed: "Error",
  commit_retried: "Warn",
  commit_shed: "Warn",
  mutations_refused: "Warn",
  commit_succeeded: "Info",
} as const;

interface LogFields {
  request_failed: { readonly method: string; readonly path: string; readonly error: string };
  commit_failed: {
    readonly queue: QueueName;
    readonly batch: number;
    readonly attempts: number;
    readonly durationMs: number;
    readonly error: string;
  };
  commit_retried: {
    readonly queue: QueueName;
    readonly attempt: number;
    readonly reason: "lost_compare_and_set" | "storage_failure";
    readonly error: string;
  };
  commit_shed: { readonly queue: QueueName } & Shed;
  mutations_refused: { readonly queue: QueueName; readonly refused: number };
  commit_succeeded: {
    readonly queue: QueueName;
    readonly revision: number;
    readonly batch: number;
    readonly bytes: number;
    readonly evicted: number;
    readonly attempts: number;
    readonly durationMs: number;
  };
}

type LogEvent = keyof typeof LEVELS;

export const logger = Logger.layer([Logger.withLeveledConsole(Logger.formatJson)]);

export function log<E extends LogEvent>(event: E, fields: LogFields[E]): Effect.Effect<void> {
  return Effect.logWithLevel(LEVELS[event])(event).pipe(Effect.annotateLogs({ ...fields }));
}

export function causeMessage(cause: Cause.Cause<unknown>): string {
  const error = Cause.squash(cause);

  return error instanceof Error ? error.message : String(error);
}
