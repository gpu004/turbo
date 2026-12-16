export const cast = JSON.stringify(1) as "1"; // expect: turbo/require-safety-comment
export const angle = <"1">JSON.stringify(1); // expect: turbo/require-safety-comment

// SAFETY: documents the next statement only
export const documented = JSON.stringify(1) as "1";
export const next = JSON.stringify(1) as "1"; // expect: turbo/require-safety-comment

// SAFETY: does not reach into the body
export function nested(): "1" {
  return JSON.stringify(1) as "1"; // expect: turbo/require-safety-comment
}

export const inline = [/* SAFETY: allowed beside the expression */ JSON.stringify(1) as "1"];

export const literal = "1" as const;

export const earlier = 1; // SAFETY: about this line, not the next one
export const uncovered = JSON.stringify(1) as "1"; // expect: turbo/require-safety-comment
