import { invalid } from './errors.js';

export type JsonObject = Record<string, unknown>;

export function object(value: unknown, label = 'body'): JsonObject {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    invalid(label + ' must be an object');
  }
  return value as JsonObject;
}

export function fields(value: JsonObject, names: readonly string[], label = 'body'): void {
  for (const key of Object.keys(value)) {
    if (!names.includes(key)) {
      invalid(label + ' has unknown field ' + key);
    }
  }
}

export function list(value: unknown, label: string, max = 10_000): unknown[] {
  if (!Array.isArray(value) || value.length > max) {
    invalid(label + ' must be an array with at most ' + max + ' entries');
  }
  return value as unknown[];
}

export function string(value: unknown, label: string, max = 256): string {
  if (typeof value !== 'string' || value.trim().length === 0 || value.length > max) {
    invalid(label + ' must be a nonempty string of at most ' + max + ' characters');
  }
  return value;
}

export function id(value: unknown, label: string): string {
  const name = string(value, label, 100);
  if (!/^[A-Za-z0-9][A-Za-z0-9_.:-]*$/.test(name)) {
    invalid(label + ' must be an identifier');
  }
  return name;
}

export function integer(
  value: unknown,
  label: string,
  min = 0,
  max = Number.MAX_SAFE_INTEGER,
): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    invalid(label + ' must be an integer in [' + min + ', ' + max + ']');
  }
  return value;
}

export function integerText(value: string, label: string, min: number, max: number): number {
  if (!/^\d{1,16}$/.test(value)) {
    invalid(label + ' must be an unsigned decimal integer');
  }
  return integer(Number(value), label, min, max);
}

export function boolean(value: unknown, label: string): boolean {
  if (typeof value !== 'boolean') {
    invalid(label + ' must be a boolean');
  }
  return value;
}

export function number(value: unknown, label: string, min: number, max: number): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < min || value > max) {
    invalid(label + ' must be a finite number in [' + min + ', ' + max + ']');
  }
  return value;
}

export function choice<T extends string>(value: unknown, label: string, choices: readonly T[]): T {
  if (typeof value !== 'string' || !(choices as readonly string[]).includes(value)) {
    invalid(label + ' must be one of ' + choices.join(', '));
  }
  return value as T;
}

export function unique<T>(array: T[], key: (item: T) => string, label: string): T[] {
  const seen = new Set<string>();
  for (const item of array) {
    const value = key(item);
    if (seen.has(value)) {
      invalid(label + ' contains duplicate ' + value);
    }
    seen.add(value);
  }
  return array;
}

