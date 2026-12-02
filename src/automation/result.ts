/**
 * A small Result type. Promises in TypeScript are not monadic, so failure
 * that is part of the domain (a terminal platform error, a rejected plan) is
 * a value, not a throw. Throws are reserved for bugs and infrastructure.
 */
type Ok<T> = { readonly ok: true; readonly value: T };
type Err<E> = { readonly ok: false; readonly error: E };
export type Result<T, E> = Ok<T> | Err<E>;

export const ok = <T>(value: T): Ok<T> => ({ ok: true, value });
export const err = <E>(error: E): Err<E> => ({ ok: false, error });
