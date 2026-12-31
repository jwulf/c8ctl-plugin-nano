/**
 * Milliseconds on the monotonic clock: for measuring elapsed time. The wall clock can be
 * set back (NTP), which would stretch a wait computed from it. Only differences mean
 * anything: never compare a value with `Clock.currentTimeMillis`.
 */
import { Clock, Effect } from "effect";

export const monotonicMillis: Effect.Effect<number> = Effect.map(Clock.monotonicTimeNanos, (ns) => Number(ns / 1_000_000n));
