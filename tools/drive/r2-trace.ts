import { Schema } from "effect";
import { Instant } from "../../src/domain.ts";

export const R2Operation = Schema.Struct({
  op: Schema.Literals(["get", "put"]),
  key: Schema.String,
  startedAt: Instant,
  ifMatch: Schema.optionalKey(Schema.String),
  result: Schema.Literals(["found", "missing", "stored", "conflict", "failed"]),
  etag: Schema.optionalKey(Schema.String),
  revision: Schema.optionalKey(Schema.Number),
  jobs: Schema.optionalKey(Schema.Number),
  error: Schema.optionalKey(Schema.String),
  landed: Schema.optionalKey(Schema.Boolean),
});

export type R2Operation = typeof R2Operation.Type;

export const R2TraceLine = Schema.fromJsonString(Schema.Struct({ r2: R2Operation }));

export const R2Fault = Schema.Struct({
  error: Schema.String,
  times: Schema.Number,
  landed: Schema.Boolean,
});

export type R2Fault = typeof R2Fault.Type;

export function faultKey(op: R2Operation["op"]): string {
  return `drive/${op}-fault.json`;
}
